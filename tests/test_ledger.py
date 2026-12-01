"""Tests for Firestore transactional state transitions, idempotency, and audit queries."""

from __future__ import annotations

from gcp_ops_pipeline.config import PipelineConfig
from gcp_ops_pipeline.ledger import FirestoreLedger
from gcp_ops_pipeline.models import EventStatus, PipelineEvent


def _make_event(event_id: str, env: str = "test") -> PipelineEvent:
    return PipelineEvent(
        event_id=event_id,
        bucket="ops-artifact-staging",
        object_name=f"{env}/{event_id}/artifact.json",
        sha256="sha-value",
        env=env,
        uploaded_by="pytest",
        encrypted_classification="enc-class",
    )


def test_transactional_claim_prevents_double_processing(
    pipeline_config: PipelineConfig, fake_firestore_client
) -> None:
    ledger = FirestoreLedger(pipeline_config, client=fake_firestore_client)
    ev = _make_event("evt-idempotent")
    ledger.record_ingested(ev)

    # Duplicate ingestion call must not overwrite existing document.
    ledger.record_ingested(_make_event("evt-idempotent", env="mutated"))
    assert ledger.get_event("evt-idempotent").env == "test"

    # First worker claims INGESTED -> PROCESSING atomically.
    assert ledger.claim_for_processing("evt-idempotent") is True
    assert ledger.get_event("evt-idempotent").status == EventStatus.PROCESSING

    # Concurrent / redelivered second claim is safely rejected.
    assert ledger.claim_for_processing("evt-idempotent") is False

    ledger.mark_completed(
        event_id="evt-idempotent",
        archive_bucket=pipeline_config.archive_bucket,
        archive_object="test/evt-idempotent/artifact.json",
        encrypted_audit_note="enc-note",
    )
    completed = ledger.get_event("evt-idempotent")
    assert completed.status == EventStatus.COMPLETED
    assert completed.archive_bucket == pipeline_config.archive_bucket


def test_query_annotate_and_purge_events(
    pipeline_config: PipelineConfig, fake_firestore_client
) -> None:
    ledger = FirestoreLedger(pipeline_config, client=fake_firestore_client)
    ledger.record_ingested(_make_event("evt-1", env="prod"))
    ledger.record_ingested(_make_event("evt-2", env="staging"))

    ledger.claim_for_processing("evt-1")
    ledger.mark_completed("evt-1", "archive", "prod/evt-1/artifact.json")

    ledger.claim_for_processing("evt-2")
    ledger.mark_failed("evt-2", "Checksum mismatch")

    completed = ledger.query_events(status=EventStatus.COMPLETED)
    assert [e.event_id for e in completed] == ["evt-1"]

    prod_events = ledger.query_events(env="prod")
    assert [e.event_id for e in prod_events] == ["evt-1"]

    ledger.annotate_event("evt-1", "kms-updated-note")
    assert ledger.get_event("evt-1").encrypted_audit_note == "kms-updated-note"

    deleted = ledger.purge_events(status=EventStatus.FAILED)
    assert deleted == 1
    assert ledger.get_event("evt-2") is None
    assert ledger.get_event("evt-1") is not None
