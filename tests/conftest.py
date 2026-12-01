"""Shared test fixtures and faithful local GCP emulator test doubles."""

from __future__ import annotations

from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any

import pytest
from google.api_core.exceptions import AlreadyExists, NotFound
from google.cloud.exceptions import NotFound as GcsNotFound

from gcp_ops_pipeline.config import PipelineConfig
from gcp_ops_pipeline.ledger import FirestoreLedger
from gcp_ops_pipeline.pipeline import PipelineService
from gcp_ops_pipeline.pubsub_client import PubSubClient
from gcp_ops_pipeline.security import LocalKmsClient, LocalSecretsClient
from gcp_ops_pipeline.storage_client import GcsStorageClient


# ---------------------------------------------------------------------------
# Fake GCS (emulates fsouza/fake-gcs-server + google-cloud-storage behavior)
# ---------------------------------------------------------------------------
class _FakeBlob:
    def __init__(self, bucket: _FakeBucket, name: str) -> None:
        self.bucket = bucket
        self.name = name
        self.metadata: dict[str, str] | None = None
        self.size: int = 0

    def upload_from_string(self, data: bytes | str, content_type: str | None = None) -> None:
        raw = data.encode("utf-8") if isinstance(data, str) else data
        self.size = len(raw)
        self.bucket._objects[self.name] = {
            "data": raw,
            "metadata": dict(self.metadata or {}),
            "content_type": content_type,
        }

    def download_as_bytes(self) -> bytes:
        if self.name not in self.bucket._objects:
            raise GcsNotFound(f"Object {self.name} not found")
        return self.bucket._objects[self.name]["data"]


class _FakeBucket:
    def __init__(self, name: str) -> None:
        self.name = name
        self.iam_configuration = SimpleNamespace(uniform_bucket_level_access_enabled=False)
        self.versioning_enabled = False
        self.lifecycle_rules: list[dict[str, Any]] = []
        self._objects: dict[str, dict[str, Any]] = {}

    def blob(self, name: str) -> _FakeBlob:
        b = _FakeBlob(self, name)
        if name in self._objects:
            b.metadata = dict(self._objects[name]["metadata"])
            b.size = len(self._objects[name]["data"])
        return b

    def patch(self) -> None:
        return None

    def copy_blob(self, src_blob: _FakeBlob, dst_bucket: _FakeBucket, new_name: str) -> _FakeBlob:
        entry = src_blob.bucket._objects[src_blob.name]
        dst_bucket._objects[new_name] = {
            "data": entry["data"],
            "metadata": dict(entry["metadata"]),
            "content_type": entry["content_type"],
        }
        return dst_bucket.blob(new_name)


class FakeGcsClient:
    """In-memory replacement for `google.cloud.storage.Client`."""

    def __init__(self) -> None:
        self.buckets: dict[str, _FakeBucket] = {}

    def get_bucket(self, name: str) -> _FakeBucket:
        if name not in self.buckets:
            raise GcsNotFound(f"Bucket {name} not found")
        return self.buckets[name]

    def bucket(self, name: str) -> _FakeBucket:
        return self.buckets.get(name) or _FakeBucket(name)

    def create_bucket(self, bucket_or_name: _FakeBucket | str, location: str | None = None) -> _FakeBucket:
        name = bucket_or_name.name if isinstance(bucket_or_name, _FakeBucket) else bucket_or_name
        if name in self.buckets:
            raise GcsNotFound(f"Bucket {name} already exists")
        created = bucket_or_name if isinstance(bucket_or_name, _FakeBucket) else _FakeBucket(name)
        self.buckets[name] = created
        return created

    def list_blobs(self, bucket_name: str, prefix: str | None = None) -> list[_FakeBlob]:
        bucket = self.get_bucket(bucket_name)
        blobs: list[_FakeBlob] = []
        for obj_name in sorted(bucket._objects):
            if prefix is None or obj_name.startswith(prefix):
                blobs.append(bucket.blob(obj_name))
        return blobs


# ---------------------------------------------------------------------------
# Fake Pub/Sub (emulates topic, pull sub, ack/nack, and Dead-Letter Topic)
# ---------------------------------------------------------------------------
@dataclass
class _QueuedMessage:
    message_id: str
    data: bytes
    attributes: dict[str, str]
    delivery_attempts: int = 0


@dataclass
class _FakeSubscription:
    name: str
    topic: str
    dead_letter_topic: str | None = None
    max_delivery_attempts: int = 5
    queue: list[_QueuedMessage] = field(default_factory=list)
    inflight: dict[str, _QueuedMessage] = field(default_factory=dict)


class _PubSubBroker:
    def __init__(self) -> None:
        self.topics: set[str] = set()
        self.subscriptions: dict[str, _FakeSubscription] = {}
        self._seq = 0

    def next_id(self) -> str:
        self._seq += 1
        return f"msg-{self._seq}"


class FakePublisherClient:
    def __init__(self, broker: _PubSubBroker) -> None:
        self._broker = broker

    @staticmethod
    def topic_path(project: str, topic: str) -> str:
        return f"projects/{project}/topics/{topic}"

    def get_topic(self, request: dict[str, Any]) -> dict[str, str]:
        name = request["topic"]
        if name not in self._broker.topics:
            raise NotFound(f"Topic {name} not found")
        return {"name": name}

    def create_topic(self, request: dict[str, Any]) -> dict[str, str]:
        name = request["name"]
        if name in self._broker.topics:
            raise AlreadyExists(f"Topic {name} already exists")
        self._broker.topics.add(name)
        return {"name": name}

    def publish(self, topic: str, data: bytes, **attributes: str) -> Any:
        if topic not in self._broker.topics:
            raise NotFound(f"Topic {topic} not found")
        msg_id = self._broker.next_id()
        for sub in self._broker.subscriptions.values():
            if sub.topic == topic:
                sub.queue.append(
                    _QueuedMessage(message_id=msg_id, data=data, attributes=dict(attributes))
                )
        return SimpleNamespace(result=lambda timeout=None: msg_id)


class FakeSubscriberClient:
    def __init__(self, broker: _PubSubBroker) -> None:
        self._broker = broker
        self._ack_seq = 0

    @staticmethod
    def subscription_path(project: str, subscription: str) -> str:
        return f"projects/{project}/subscriptions/{subscription}"

    def get_subscription(self, request: dict[str, Any]) -> dict[str, Any]:
        name = request["subscription"]
        if name not in self._broker.subscriptions:
            raise NotFound(f"Subscription {name} not found")
        return {"name": name}

    def create_subscription(self, request: dict[str, Any]) -> dict[str, Any]:
        name = request["name"]
        if name in self._broker.subscriptions:
            raise AlreadyExists(f"Subscription {name} already exists")
        dlp = request.get("dead_letter_policy")
        dlt_topic = dlp.dead_letter_topic if dlp else None
        max_attempts = dlp.max_delivery_attempts if dlp else 5
        self._broker.subscriptions[name] = _FakeSubscription(
            name=name,
            topic=request["topic"],
            dead_letter_topic=dlt_topic,
            max_delivery_attempts=max_attempts,
        )
        return {"name": name}

    def pull(self, request: dict[str, Any], timeout: float | None = None) -> Any:
        sub = self._broker.subscriptions[request["subscription"]]
        max_messages = request["max_messages"]
        received = []
        while sub.queue and len(received) < max_messages:
            item = sub.queue.pop(0)
            item.delivery_attempts += 1
            self._ack_seq += 1
            ack_id = f"ack-{self._ack_seq}"
            sub.inflight[ack_id] = item
            received.append(
                SimpleNamespace(
                    ack_id=ack_id,
                    message=SimpleNamespace(
                        message_id=item.message_id,
                        data=item.data,
                        attributes=item.attributes,
                    ),
                )
            )
        return SimpleNamespace(received_messages=received)

    def acknowledge(self, request: dict[str, Any]) -> None:
        sub = self._broker.subscriptions[request["subscription"]]
        for ack_id in request["ack_ids"]:
            sub.inflight.pop(ack_id, None)

    def modify_ack_deadline(self, request: dict[str, Any]) -> None:
        sub = self._broker.subscriptions[request["subscription"]]
        if request["ack_deadline_seconds"] != 0:
            return
        for ack_id in request["ack_ids"]:
            item = sub.inflight.pop(ack_id, None)
            if item is None:
                continue
            if sub.dead_letter_topic and item.delivery_attempts >= sub.max_delivery_attempts:
                # Route poison-pill message to the Dead-Letter Topic subscribers.
                for dlt_sub in self._broker.subscriptions.values():
                    if dlt_sub.topic == sub.dead_letter_topic:
                        dlt_sub.queue.append(
                            _QueuedMessage(
                                message_id=item.message_id,
                                data=item.data,
                                attributes=dict(item.attributes),
                            )
                        )
            else:
                sub.queue.append(item)


# ---------------------------------------------------------------------------
# Fake Firestore (supports transactions, queries, and deletes)
# ---------------------------------------------------------------------------
class _FakeDocSnapshot:
    def __init__(self, doc_ref: _FakeDocRef, data: dict[str, Any] | None) -> None:
        self.reference = doc_ref
        self._data = dict(data) if data is not None else None

    @property
    def exists(self) -> bool:
        return self._data is not None

    def to_dict(self) -> dict[str, Any]:
        assert self._data is not None
        return dict(self._data)


class _FakeTransaction:
    def __init__(self) -> None:
        self._max_attempts = 5
        self._read_only = False
        self._id = b"fake-txn"
        self._pending_updates: list[tuple[_FakeDocRef, dict[str, Any]]] = []

    def _clean_up(self) -> None:
        self._pending_updates.clear()

    def _begin(self, retry_id: bytes | None = None) -> None:
        self._pending_updates.clear()

    def update(self, doc_ref: _FakeDocRef, fields: dict[str, Any]) -> None:
        self._pending_updates.append((doc_ref, dict(fields)))

    def _commit(self) -> None:
        for doc_ref, fields in self._pending_updates:
            doc_ref.update(fields)
        self._pending_updates.clear()

    def _rollback(self) -> None:
        self._pending_updates.clear()


class _FakeDocRef:
    def __init__(self, store: dict[str, dict[str, Any]], doc_id: str) -> None:
        self._store = store
        self.id = doc_id

    def get(self, transaction: _FakeTransaction | None = None) -> _FakeDocSnapshot:
        return _FakeDocSnapshot(self, self._store.get(self.id))

    def set(self, data: dict[str, Any]) -> None:
        self._store[self.id] = dict(data)

    def update(self, fields: dict[str, Any]) -> None:
        if self.id not in self._store:
            raise KeyError(f"Document {self.id} does not exist")
        self._store[self.id].update(fields)

    def delete(self) -> None:
        self._store.pop(self.id, None)


class _FakeQuery:
    def __init__(
        self,
        store: dict[str, dict[str, Any]],
        filters: list[tuple[str, str, Any]] | None = None,
        limit_val: int | None = None,
    ) -> None:
        self._store = store
        self._filters = filters or []
        self._limit = limit_val

    def where(self, field_name: str, op: str, value: Any) -> _FakeQuery:
        return _FakeQuery(
            self._store, [*self._filters, (field_name, op, value)], self._limit
        )

    def limit(self, count: int) -> _FakeQuery:
        return _FakeQuery(self._store, list(self._filters), count)

    def stream(self) -> list[_FakeDocSnapshot]:
        results: list[_FakeDocSnapshot] = []
        for doc_id, data in list(self._store.items()):
            matched = all(data.get(k) == v for k, _, v in self._filters)
            if matched:
                results.append(_FakeDocSnapshot(_FakeDocRef(self._store, doc_id), data))
        if self._limit is not None:
            results = results[: self._limit]
        return results


class _FakeCollection(_FakeQuery):
    def document(self, doc_id: str) -> _FakeDocRef:
        return _FakeDocRef(self._store, doc_id)


class FakeFirestoreClient:
    def __init__(self) -> None:
        self._collections: dict[str, dict[str, dict[str, Any]]] = {}

    def collection(self, name: str) -> _FakeCollection:
        store = self._collections.setdefault(name, {})
        return _FakeCollection(store)

    def transaction(self) -> _FakeTransaction:
        return _FakeTransaction()


# ---------------------------------------------------------------------------
# Pytest Fixtures
# ---------------------------------------------------------------------------
@pytest.fixture
def pipeline_config() -> PipelineConfig:
    return PipelineConfig(
        project_id="local-ops-project",
        location="us-central1",
        local_emulator_mode=True,
        storage_emulator_host="http://localhost:4443",
        pubsub_emulator_host="localhost:8085",
        firestore_emulator_host="localhost:8080",
        staging_bucket="ops-artifact-staging",
        archive_bucket="ops-artifact-processed",
        archive_after_days=30,
        pubsub_topic_id="artifact-ingested-events",
        pubsub_subscription_id="artifact-worker-sub",
        pubsub_dlt_topic_id="artifact-ingested-dlt",
        pubsub_dlt_subscription_id="artifact-ingested-dlt-sub",
        pubsub_max_delivery_attempts=3,
        firestore_collection="pipeline_events",
        secret_webhook_id="pipeline-webhook-signing-key",
        kms_key_ring="ops-pipeline-ring",
        kms_crypto_key="artifact-metadata-key",
        local_kms_passphrase="pytest-deterministic-passphrase",
        app_env="test",
        uploaded_by="pytest-runner",
    )


@pytest.fixture
def fake_broker() -> _PubSubBroker:
    return _PubSubBroker()


@pytest.fixture
def fake_gcs_client() -> FakeGcsClient:
    return FakeGcsClient()


@pytest.fixture
def fake_firestore_client() -> FakeFirestoreClient:
    return FakeFirestoreClient()


@pytest.fixture
def pubsub_client(pipeline_config: PipelineConfig, fake_broker: _PubSubBroker) -> PubSubClient:
    return PubSubClient(
        pipeline_config,
        publisher=FakePublisherClient(fake_broker),
        subscriber=FakeSubscriberClient(fake_broker),
    )


@pytest.fixture
def pipeline_service(
    pipeline_config: PipelineConfig,
    fake_broker: _PubSubBroker,
    fake_gcs_client: FakeGcsClient,
    fake_firestore_client: FakeFirestoreClient,
) -> PipelineService:
    secrets = LocalSecretsClient()
    kms = LocalKmsClient(passphrase=pipeline_config.local_kms_passphrase)
    storage_client = GcsStorageClient(pipeline_config, client=fake_gcs_client)
    pubsub_client = PubSubClient(
        pipeline_config,
        publisher=FakePublisherClient(fake_broker),
        subscriber=FakeSubscriberClient(fake_broker),
    )
    ledger = FirestoreLedger(pipeline_config, client=fake_firestore_client)
    return PipelineService(
        config=pipeline_config,
        secrets=secrets,
        kms=kms,
        storage=storage_client,
        pubsub=pubsub_client,
        ledger=ledger,
    )
