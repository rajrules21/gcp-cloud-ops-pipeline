"""Google Cloud Pub/Sub client supporting Dead-Letter Topics and idempotent pull workers."""

from __future__ import annotations

import logging
from typing import Callable

from google.api_core.exceptions import AlreadyExists, NotFound
from google.auth.credentials import AnonymousCredentials
from google.cloud import pubsub_v1
from google.pubsub_v1.types import DeadLetterPolicy

from .config import PipelineConfig
from .logging_utils import get_logger, log_event
from .models import IngestEventMessage


class PubSubClient:
    """Manages Pub/Sub topics, DLT subscriptions, event publishing, and pull consumption."""

    def __init__(
        self,
        config: PipelineConfig,
        publisher: pubsub_v1.PublisherClient | None = None,
        subscriber: pubsub_v1.SubscriberClient | None = None,
    ) -> None:
        self._config = config
        self._logger = get_logger(__name__)
        creds = AnonymousCredentials() if config.local_emulator_mode else None
        # Publisher/Subscriber clients automatically honor PUBSUB_EMULATOR_HOST when set
        self._publisher = publisher or pubsub_v1.PublisherClient(credentials=creds)
        self._subscriber = subscriber or pubsub_v1.SubscriberClient(credentials=creds)

    @property
    def topic_path(self) -> str:
        return self._publisher.topic_path(self._config.project_id, self._config.pubsub_topic_id)

    @property
    def subscription_path(self) -> str:
        return self._subscriber.subscription_path(
            self._config.project_id, self._config.pubsub_subscription_id
        )

    @property
    def dlt_topic_path(self) -> str:
        return self._publisher.topic_path(self._config.project_id, self._config.pubsub_dlt_topic_id)

    @property
    def dlt_subscription_path(self) -> str:
        return self._subscriber.subscription_path(
            self._config.project_id, self._config.pubsub_dlt_subscription_id
        )

    def _ensure_topic(self, path: str) -> None:
        try:
            self._publisher.get_topic(request={"topic": path})
        except NotFound:
            try:
                self._publisher.create_topic(request={"name": path})
            except AlreadyExists:
                pass

    def _ensure_subscription(
        self,
        sub_path: str,
        topic_path: str,
        dead_letter_topic: str | None = None,
    ) -> None:
        try:
            self._subscriber.get_subscription(request={"subscription": sub_path})
            return
        except NotFound:
            pass

        request: dict[str, object] = {
            "name": sub_path,
            "topic": topic_path,
            "ack_deadline_seconds": 60,
        }
        if dead_letter_topic:
            # Route poison-pill messages to the Dead-Letter Topic after max_delivery_attempts
            request["dead_letter_policy"] = DeadLetterPolicy(
                dead_letter_topic=dead_letter_topic,
                max_delivery_attempts=self._config.pubsub_max_delivery_attempts,
            )
        try:
            self._subscriber.create_subscription(request=request)
        except AlreadyExists:
            pass

    def ensure_topology(self) -> None:
        """Provision primary topic, DLT topic + subscription, and DLT-backed worker subscription."""
        # Provision DLT topic & subscription first so the primary subscription can reference it
        self._ensure_topic(self.dlt_topic_path)
        self._ensure_subscription(self.dlt_subscription_path, self.dlt_topic_path)
        self._ensure_topic(self.topic_path)
        self._ensure_subscription(
            self.subscription_path,
            self.topic_path,
            dead_letter_topic=self.dlt_topic_path,
        )

    def publish_event(self, event: IngestEventMessage, timeout: float = 15.0) -> str:
        """Publish an ingestion event JSON payload and return the Pub/Sub message ID."""
        future = self._publisher.publish(
            self.topic_path,
            event.to_json_bytes(),
            event_id=event.event_id,
            env=event.env,
            sha256=event.sha256,
        )
        return str(future.result(timeout=timeout))

    def pull_once(
        self,
        handler: Callable[[IngestEventMessage], None],
        max_messages: int = 10,
        timeout: float = 5.0,
    ) -> tuple[int, int]:
        """Synchronously pull pending messages; ack on success, nack on transient error.

        Returns:
            Tuple of `(acked_count, nacked_count)`.
        """
        response = self._subscriber.pull(
            request={
                "subscription": self.subscription_path,
                "max_messages": max_messages,
            },
            timeout=timeout,
        )
        acked = 0
        nacked = 0

        for received in response.received_messages:
            ack_id = received.ack_id
            try:
                event = IngestEventMessage.from_json_bytes(received.message.data)
                handler(event)
                # Ack ONLY after durable Firestore + GCS persistence succeeds (at-least-once safety)
                self._subscriber.acknowledge(
                    request={
                        "subscription": self.subscription_path,
                        "ack_ids": [ack_id],
                    }
                )
                acked += 1
            except Exception as exc:
                # Explicitly reset ack deadline to 0 (nack) so Pub/Sub retries or routes to DLT.
                log_event(
                    self._logger,
                    logging.ERROR,
                    "Failed processing Pub/Sub message; nacking for redelivery",
                    error=str(exc),
                )
                self._subscriber.modify_ack_deadline(
                    request={
                        "subscription": self.subscription_path,
                        "ack_ids": [ack_id],
                        "ack_deadline_seconds": 0,
                    }
                )
                nacked += 1

        return acked, nacked

    def stream_forever(self, handler: Callable[[IngestEventMessage], None]) -> None:
        """Consume messages via streaming pull until interrupted."""

        def _callback(message: pubsub_v1.subscriber.message.Message) -> None:
            try:
                event = IngestEventMessage.from_json_bytes(message.data)
                handler(event)
                message.ack()
            except Exception as exc:
                log_event(
                    self._logger,
                    logging.ERROR,
                    "Streaming pull handler failed; nacking message",
                    error=str(exc),
                )
                message.nack()

        streaming_pull_future = self._subscriber.subscribe(
            self.subscription_path, callback=_callback
        )
        try:
            streaming_pull_future.result()
        except KeyboardInterrupt:
            streaming_pull_future.cancel()
            streaming_pull_future.result()
