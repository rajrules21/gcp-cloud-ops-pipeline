"""Tests for Pub/Sub topic/DLT provisioning, publish/ack flow, and poison-pill DLT routing."""

from __future__ import annotations

from gcp_ops_pipeline.config import PipelineConfig
from gcp_ops_pipeline.models import IngestEventMessage
from gcp_ops_pipeline.pubsub_client import PubSubClient


def test_pubsub_publish_and_ack_flow(
    pipeline_config: PipelineConfig, pubsub_client: PubSubClient
) -> None:
    pubsub_client.ensure_topology()

    event = IngestEventMessage(
        event_id="evt-100",
        bucket=pipeline_config.staging_bucket,
        object_name="test/evt-100/sample.json",
        sha256="abc123",
        timestamp="2026-12-01T00:00:00Z",
        encrypted_classification="ciphertext-b64",
        env="test",
    )
    msg_id = pubsub_client.publish_event(event)
    assert msg_id.startswith("msg-")

    seen: list[IngestEventMessage] = []
    acked, nacked = pubsub_client.pull_once(seen.append, max_messages=5)

    assert (acked, nacked) == (1, 0)
    assert seen == [event]
    # Queue and inflight should now be empty after ack.
    assert pubsub_client.pull_once(seen.append, max_messages=5) == (0, 0)


def test_pubsub_nacks_and_routes_poison_pill_to_dlt(
    pipeline_config: PipelineConfig, pubsub_client: PubSubClient, fake_broker
) -> None:
    pubsub_client.ensure_topology()

    event = IngestEventMessage(
        event_id="evt-poison",
        bucket=pipeline_config.staging_bucket,
        object_name="test/evt-poison/bad.json",
        sha256="deadbeef",
        timestamp="2026-12-01T00:00:00Z",
        encrypted_classification="ciphertext-b64",
    )
    pubsub_client.publish_event(event)

    def failing_handler(_: IngestEventMessage) -> None:
        raise RuntimeError("Simulated transient downstream failure")

    # Max delivery attempts is 3 in test fixture.
    for _ in range(pipeline_config.pubsub_max_delivery_attempts):
        acked, nacked = pubsub_client.pull_once(failing_handler, max_messages=1)
        assert (acked, nacked) == (0, 1)

    # Primary subscription should now be empty; DLT subscription should contain the poison pill.
    assert pubsub_client.pull_once(lambda _: None, max_messages=5) == (0, 0)
    dlt_sub = fake_broker.subscriptions[pubsub_client.dlt_subscription_path]
    assert len(dlt_sub.queue) == 1
    assert IngestEventMessage.from_json_bytes(dlt_sub.queue[0].data) == event
