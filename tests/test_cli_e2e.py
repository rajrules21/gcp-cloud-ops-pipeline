"""End-to-end integration tests for PipelineService and unified Click CLI."""

from __future__ import annotations

import json
from pathlib import Path

from click.testing import CliRunner

from gcp_ops_pipeline import cli
from gcp_ops_pipeline.models import EventStatus, IngestEventMessage
from gcp_ops_pipeline.pipeline import PipelineService


def test_end_to_end_pipeline_lifecycle_and_duplicate_delivery(
    pipeline_service: PipelineService,
    tmp_path: Path,
) -> None:
    bootstrap_info = pipeline_service.bootstrap()
    assert bootstrap_info["staging_bucket"] == "ops-artifact-staging"

    artifact = tmp_path / "manifest.json"
    artifact.write_text('{"service":"orders","version":"2.1.0"}', encoding="utf-8")

    ingested = pipeline_service.ingest(
        file_path=artifact,
        classification="RESTRICTED-FINANCE",
        env="staging",
    )
    assert ingested.status == EventStatus.INGESTED

    acked, nacked = pipeline_service.run_worker_once(max_messages=5)
    assert (acked, nacked) == (1, 0)

    # Simulate duplicate Pub/Sub redelivery of the same event_id.
    duplicate_msg = IngestEventMessage(
        event_id=ingested.event_id,
        bucket=ingested.bucket,
        object_name=ingested.object_name,
        sha256=ingested.sha256,
        timestamp=ingested.created_at,
        encrypted_classification=ingested.encrypted_classification,
        env="staging",
    )
    pipeline_service.process_event(duplicate_msg)

    records = pipeline_service.audit(status=EventStatus.COMPLETED, env="staging")
    assert len(records) == 1
    assert records[0].classification == "RESTRICTED-FINANCE"
    assert "Verified SHA-256" in (records[0].audit_note or "")


def test_checksum_mismatch_marks_event_failed(
    pipeline_service: PipelineService,
    tmp_path: Path,
) -> None:
    pipeline_service.bootstrap()
    artifact = tmp_path / "payload.txt"
    artifact.write_text("original-bytes", encoding="utf-8")

    ingested = pipeline_service.ingest(file_path=artifact)

    # Corrupt object in staging bucket before worker processes it.
    bucket = pipeline_service.storage._client.get_bucket(ingested.bucket)
    bucket._objects[ingested.object_name]["data"] = b"tampered-bytes"

    acked, nacked = pipeline_service.run_worker_once(max_messages=5)
    assert (acked, nacked) == (1, 0)

    failed = pipeline_service.ledger.get_event(ingested.event_id)
    assert failed is not None
    assert failed.status == EventStatus.FAILED
    assert "Checksum mismatch" in (failed.error_message or "")


def test_cli_end_to_end_commands(
    pipeline_service: PipelineService,
    monkeypatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(cli, "_build_service", lambda: pipeline_service)
    artifact = tmp_path / "cli-sample.json"
    artifact.write_text('{"ok":true}', encoding="utf-8")

    runner = CliRunner()

    res_boot = runner.invoke(cli.main, ["bootstrap"])
    assert res_boot.exit_code == 0

    res_ingest = runner.invoke(
        cli.main,
        ["ingest", "--file", str(artifact), "--classification", "INTERNAL-SRE"],
    )
    assert res_ingest.exit_code == 0
    event_id = json.loads(res_ingest.output)["event_id"]

    res_worker = runner.invoke(cli.main, ["worker", "--once"])
    assert res_worker.exit_code == 0
    assert json.loads(res_worker.output) == {"acked": 1, "nacked": 0}

    res_audit = runner.invoke(cli.main, ["audit", "--status", "COMPLETED"])
    assert res_audit.exit_code == 0
    audit_items = json.loads(res_audit.output)
    assert len(audit_items) == 1
    assert audit_items[0]["event_id"] == event_id
    assert audit_items[0]["classification"] == "INTERNAL-SRE"

    res_annotate = runner.invoke(
        cli.main, ["annotate", "--event-id", event_id, "--note", "Reviewed by on-call"]
    )
    assert res_annotate.exit_code == 0

    res_purge = runner.invoke(cli.main, ["purge", "--status", "COMPLETED"])
    assert res_purge.exit_code == 0
    assert json.loads(res_purge.output) == {"deleted": 1}
