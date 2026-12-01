"""Unified CLI entrypoint for bootstrapping, ingesting, processing, and auditing."""

from __future__ import annotations

import json
from dataclasses import asdict
from pathlib import Path

import click

from .config import PipelineConfig
from .models import EventStatus
from .pipeline import PipelineService


def _build_service() -> PipelineService:
    config = PipelineConfig.from_env()
    return PipelineService(config=config)


@click.group()
def main() -> None:
    """GCP Cloud Engineering & Python Automation Pipeline CLI."""


@main.command()
@click.option(
    "--webhook-secret",
    default="dev-webhook-signing-token-v1",
    show_default=True,
    help="Initial webhook signing secret stored in Secret Manager (or local adapter).",
)
def bootstrap(webhook_secret: str) -> None:
    """Initialize GCS buckets, Pub/Sub topics/subscriptions/DLT, and baseline secrets."""
    service = _build_service()
    result = service.bootstrap(webhook_secret_value=webhook_secret)
    click.echo(json.dumps(result, indent=2))


@main.command()
@click.option(
    "--file",
    "file_path",
    required=True,
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="Path to the artifact file to ingest.",
)
@click.option(
    "--classification",
    default="CONFIDENTIAL-INTERNAL",
    show_default=True,
    help="Sensitive classification label encrypted via Cloud KMS.",
)
@click.option("--env", default=None, help="Target environment tag (overrides APP_ENV).")
@click.option("--uploaded-by", default=None, help="Actor metadata (overrides UPLOADED_BY).")
def ingest(
    file_path: Path,
    classification: str,
    env: str | None,
    uploaded_by: str | None,
) -> None:
    """Upload artifact to GCS, encrypt metadata via KMS, record INGESTED, and publish event."""
    service = _build_service()
    event = service.ingest(
        file_path=file_path,
        classification=classification,
        env=env,
        uploaded_by=uploaded_by,
    )
    click.echo(json.dumps(event.to_dict(), indent=2))


@main.command()
@click.option("--once", is_flag=True, help="Pull one batch synchronously and exit.")
@click.option("--max-messages", default=10, show_default=True, type=int)
def worker(once: bool, max_messages: int) -> None:
    """Consume Pub/Sub events, verify GCS checksums, archive objects, and update Firestore."""
    service = _build_service()
    if once:
        acked, nacked = service.run_worker_once(max_messages=max_messages)
        click.echo(json.dumps({"acked": acked, "nacked": nacked}, indent=2))
    else:
        click.echo("Starting streaming Pub/Sub worker (Ctrl+C to stop)...")
        service.run_worker_continuous()


@main.command()
@click.option(
    "--status",
    type=click.Choice([s.value for s in EventStatus], case_sensitive=False),
    default=None,
    help="Filter events by lifecycle status.",
)
@click.option("--env", default=None, help="Filter events by environment.")
@click.option("--limit", default=25, show_default=True, type=int)
def audit(status: str | None, env: str | None, limit: int) -> None:
    """Query Firestore ledger records and decrypt KMS-protected audit fields."""
    service = _build_service()
    parsed_status = EventStatus(status.upper()) if status else None
    records = service.audit(status=parsed_status, env=env, limit=limit)
    click.echo(json.dumps([asdict(r) for r in records], indent=2))


@main.command()
@click.option("--event-id", required=True, help="Firestore event_id to annotate.")
@click.option("--note", required=True, help="Plaintext note to encrypt via KMS and store.")
def annotate(event_id: str, note: str) -> None:
    """Encrypt and attach an operator note to an existing Firestore event."""
    service = _build_service()
    service.annotate(event_id=event_id, note=note)
    click.echo(json.dumps({"event_id": event_id, "annotated": True}, indent=2))


@main.command()
@click.option(
    "--status",
    type=click.Choice([s.value for s in EventStatus], case_sensitive=False),
    default=None,
    help="Only purge events matching this status.",
)
def purge(status: str | None) -> None:
    """Purge test records from the Firestore ledger."""
    service = _build_service()
    parsed_status = EventStatus(status.upper()) if status else None
    deleted = service.purge(status=parsed_status)
    click.echo(json.dumps({"deleted": deleted}, indent=2))


if __name__ == "__main__":
    main()
