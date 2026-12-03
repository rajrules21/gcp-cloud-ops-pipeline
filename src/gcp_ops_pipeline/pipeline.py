"""End-to-end orchestration layer combining Secret Manager, KMS, GCS, Pub/Sub, and Firestore."""

from __future__ import annotations

import logging
import time
import uuid
from dataclasses import dataclass
from pathlib import Path

from .config import PipelineConfig
from .ledger import FirestoreLedger
from .logging_utils import get_logger, log_event
from .models import EventStatus, IngestEventMessage, PipelineEvent, utc_now_iso
from .pubsub_client import PubSubClient
from .security import KmsProvider, SecretsProvider, build_kms_provider, build_secrets_provider
from .storage_client import GcsStorageClient, compute_sha256_bytes


@dataclass(frozen=True)
class AuditRecord:
    """Human-readable audit summary returned by `PipelineService.audit()`."""

    event_id: str
    status: str
    env: str
    bucket: str
    object_name: str
    sha256: str
    classification: str
    audit_note: str | None
    archive_object: str | None
    error_message: str | None
    updated_at: str


class PipelineService:
    """Coordinates bootstrap, artifact ingestion, worker consumption, and auditing."""

    def __init__(
        self,
        config: PipelineConfig,
        secrets: SecretsProvider | None = None,
        kms: KmsProvider | None = None,
        storage: GcsStorageClient | None = None,
        pubsub: PubSubClient | None = None,
        ledger: FirestoreLedger | None = None,
    ) -> None:
        self.config = config
        self.secrets = secrets or build_secrets_provider(config)
        self.kms = kms or build_kms_provider(config)
        self.storage = storage or GcsStorageClient(config)
        self.pubsub = pubsub or PubSubClient(config)
        self.ledger = ledger or FirestoreLedger(config)
        self._logger = get_logger(__name__)

    def bootstrap(self, webhook_secret_value: str = "dev-webhook-signing-token-v1") -> dict[str, str]:
        """Initialize buckets, Pub/Sub topics/subscriptions/DLT, and baseline secret."""
        self.storage.ensure_bucket(
            self.config.staging_bucket,
            enable_versioning=True,
            expire_after_days=self.config.archive_after_days,
        )
        self.storage.ensure_bucket(self.config.archive_bucket, enable_versioning=True)
        self.pubsub.ensure_topology()
        secret_version = self.secrets.add_secret_version(
            self.config.secret_webhook_id, webhook_secret_value
        )
        log_event(
            self._logger,
            logging.INFO,
            "Pipeline infrastructure bootstrapped",
            staging_bucket=self.config.staging_bucket,
            archive_bucket=self.config.archive_bucket,
            topic=self.config.pubsub_topic_id,
            dlt_topic=self.config.pubsub_dlt_topic_id,
            secret_version=secret_version,
        )
        return {
            "staging_bucket": self.config.staging_bucket,
            "archive_bucket": self.config.archive_bucket,
            "topic": self.config.pubsub_topic_id,
            "subscription": self.config.pubsub_subscription_id,
            "dlt_topic": self.config.pubsub_dlt_topic_id,
            "secret_version": secret_version,
        }

    def ingest(
        self,
        file_path: Path,
        classification: str = "CONFIDENTIAL-INTERNAL",
        env: str | None = None,
        uploaded_by: str | None = None,
    ) -> PipelineEvent:
        """Upload artifact to GCS, encrypt classification with KMS, record INGESTED, publish event."""
        if not file_path.is_file():
            raise FileNotFoundError(f"Artifact file not found: {file_path}")

        start = time.monotonic()
        event_id = str(uuid.uuid4())
        target_env = env or self.config.app_env
        actor = uploaded_by or self.config.uploaded_by
        object_name = f"{target_env}/{event_id}/{file_path.name}"

        # 1. Encrypt sensitive classification via Cloud KMS, binding event_id as AAD
        encrypted_classification = self.kms.encrypt(classification, aad=event_id)
        # 2. Upload artifact to GCS staging with SHA-256 and custom x-goog-meta-* tags
        sha256, _ = self.storage.upload_artifact(
            bucket_name=self.config.staging_bucket,
            file_path=file_path,
            object_name=object_name,
            uploaded_by=actor,
            env=target_env,
            extra_metadata={"event-id": event_id},
        )

        # 3. Record durable INGESTED state in Firestore before emitting the Pub/Sub event
        now = utc_now_iso()
        ledger_event = PipelineEvent(
            event_id=event_id,
            bucket=self.config.staging_bucket,
            object_name=object_name,
            sha256=sha256,
            env=target_env,
            uploaded_by=actor,
            encrypted_classification=encrypted_classification,
            status=EventStatus.INGESTED,
            created_at=now,
            updated_at=now,
        )
        self.ledger.record_ingested(ledger_event)

        # 4. Publish asynchronous notification so background workers can process & archive
        message = IngestEventMessage(
            event_id=event_id,
            bucket=self.config.staging_bucket,
            object_name=object_name,
            sha256=sha256,
            timestamp=now,
            encrypted_classification=encrypted_classification,
            env=target_env,
            uploaded_by=actor,
        )
        msg_id = self.pubsub.publish_event(message)

        elapsed_ms = round((time.monotonic() - start) * 1000, 2)
        log_event(
            self._logger,
            logging.INFO,
            "Artifact ingested and event published",
            event_id=event_id,
            object_name=object_name,
            sha256=sha256,
            pubsub_message_id=msg_id,
            duration_ms=elapsed_ms,
        )
        return ledger_event

    def process_event(self, message: IngestEventMessage) -> None:
        """Idempotently process one Pub/Sub event: claim -> verify SHA-256 -> archive -> COMPLETE."""
        start = time.monotonic()
        # Atomically claim INGESTED -> PROCESSING; skip safely on duplicate Pub/Sub redeliveries
        claimed = self.ledger.claim_for_processing(message.event_id)
        if not claimed:
            log_event(
                self._logger,
                logging.INFO,
                "Skipping duplicate or already-claimed event",
                event_id=message.event_id,
            )
            return

        try:
            # Verify byte integrity in staging against the SHA-256 recorded at ingestion
            payload = self.storage.download_bytes(message.bucket, message.object_name)
            actual_sha256 = compute_sha256_bytes(payload)
            if actual_sha256 != message.sha256:
                # Permanent integrity failure: mark FAILED and return (allow ack) instead of infinite retry
                reason = f"Checksum mismatch: expected {message.sha256}, got {actual_sha256}"
                self.ledger.mark_failed(message.event_id, reason)
                log_event(
                    self._logger,
                    logging.ERROR,
                    "Artifact integrity verification failed",
                    event_id=message.event_id,
                    reason=reason,
                )
                return

            classification = self.kms.decrypt(
                message.encrypted_classification, aad=message.event_id
            )
            # Promote verified object to the processed archive bucket and write KMS-encrypted audit note
            archive_object = self.storage.copy_to_archive(
                source_bucket=message.bucket,
                object_name=message.object_name,
                archive_bucket=self.config.archive_bucket,
            )
            audit_note = (
                f"Verified SHA-256 ({actual_sha256[:12]}...) for classification={classification}"
            )
            encrypted_note = self.kms.encrypt(audit_note, aad=message.event_id)
            self.ledger.mark_completed(
                event_id=message.event_id,
                archive_bucket=self.config.archive_bucket,
                archive_object=archive_object,
                encrypted_audit_note=encrypted_note,
            )

            elapsed_ms = round((time.monotonic() - start) * 1000, 2)
            log_event(
                self._logger,
                logging.INFO,
                "Event processed and archived",
                event_id=message.event_id,
                archive_bucket=self.config.archive_bucket,
                archive_object=archive_object,
                duration_ms=elapsed_ms,
            )
        except Exception as exc:
            self.ledger.mark_failed(message.event_id, str(exc))
            raise

    def run_worker_once(self, max_messages: int = 10) -> tuple[int, int]:
        """Pull and process one batch of pending Pub/Sub messages."""
        return self.pubsub.pull_once(self.process_event, max_messages=max_messages)

    def run_worker_continuous(self) -> None:
        """Start streaming worker loop until interrupted."""
        self.pubsub.stream_forever(self.process_event)

    def audit(
        self,
        status: EventStatus | None = None,
        env: str | None = None,
        limit: int = 25,
    ) -> list[AuditRecord]:
        """Query Firestore events and decrypt KMS-protected fields for operator display."""
        events = self.ledger.query_events(status=status, env=env, limit=limit)
        records: list[AuditRecord] = []
        for ev in events:
            classification = self.kms.decrypt(ev.encrypted_classification, aad=ev.event_id)
            note = (
                self.kms.decrypt(ev.encrypted_audit_note, aad=ev.event_id)
                if ev.encrypted_audit_note
                else None
            )
            records.append(
                AuditRecord(
                    event_id=ev.event_id,
                    status=ev.status.value,
                    env=ev.env,
                    bucket=ev.bucket,
                    object_name=ev.object_name,
                    sha256=ev.sha256,
                    classification=classification,
                    audit_note=note,
                    archive_object=ev.archive_object,
                    error_message=ev.error_message,
                    updated_at=ev.updated_at,
                )
            )
        return records

    def annotate(self, event_id: str, note: str) -> None:
        """Encrypt and attach an operator audit note to an existing Firestore record."""
        encrypted_note = self.kms.encrypt(note, aad=event_id)
        self.ledger.annotate_event(event_id, encrypted_note)

    def purge(self, status: EventStatus | None = None) -> int:
        """Delete test ledger entries optionally filtered by status."""
        return self.ledger.purge_events(status=status)
