"""Firestore stateful audit ledger with atomic transactional state transitions."""

from __future__ import annotations

from google.auth.credentials import AnonymousCredentials
from google.cloud import firestore

from .config import PipelineConfig
from .models import EventStatus, PipelineEvent, utc_now_iso


class FirestoreLedger:
    """Stores artifact job records and enforces idempotent transactional state transitions."""

    def __init__(self, config: PipelineConfig, client: firestore.Client | None = None) -> None:
        self._config = config
        if client is not None:
            self._db = client
        elif config.local_emulator_mode:
            self._db = firestore.Client(
                project=config.project_id,
                credentials=AnonymousCredentials(),
            )
        else:
            self._db = firestore.Client(project=config.project_id)
        self._collection = self._db.collection(config.firestore_collection)

    def record_ingested(self, event: PipelineEvent) -> None:
        """Persist initial INGESTED state idempotently (does not overwrite existing state)."""
        doc_ref = self._collection.document(event.event_id)
        snapshot = doc_ref.get()
        # Guard against overwriting an already-PROCESSING or COMPLETED event on retry
        if not snapshot.exists:
            doc_ref.set(event.to_dict())

    def get_event(self, event_id: str) -> PipelineEvent | None:
        """Fetch a single ledger entry by event_id."""
        snapshot = self._collection.document(event_id).get()
        if not snapshot.exists:
            return None
        return PipelineEvent.from_dict(snapshot.to_dict())

    def claim_for_processing(self, event_id: str) -> bool:
        """Atomically transition INGESTED -> PROCESSING inside a Firestore transaction.

        Returns True if this worker claimed the event, False if already claimed/completed.
        """
        doc_ref = self._collection.document(event_id)
        transaction = self._db.transaction()

        @firestore.transactional
        def _transition(txn: firestore.Transaction) -> bool:
            # Optimistic concurrency lock: only one worker can observe INGESTED and flip to PROCESSING
            snapshot = doc_ref.get(transaction=txn)
            if not snapshot.exists:
                return False
            data = snapshot.to_dict()
            if data.get("status") != EventStatus.INGESTED.value:
                return False
            txn.update(
                doc_ref,
                {
                    "status": EventStatus.PROCESSING.value,
                    "updated_at": utc_now_iso(),
                },
            )
            return True

        return bool(_transition(transaction))

    def mark_completed(
        self,
        event_id: str,
        archive_bucket: str,
        archive_object: str,
        encrypted_audit_note: str | None = None,
    ) -> None:
        """Mark an event COMPLETED with archive location and optional KMS audit note."""
        update_fields: dict[str, object] = {
            "status": EventStatus.COMPLETED.value,
            "archive_bucket": archive_bucket,
            "archive_object": archive_object,
            "updated_at": utc_now_iso(),
            "error_message": None,
        }
        if encrypted_audit_note is not None:
            update_fields["encrypted_audit_note"] = encrypted_audit_note
        self._collection.document(event_id).update(update_fields)

    def mark_failed(self, event_id: str, error_message: str) -> None:
        """Mark an event FAILED with diagnostic reason."""
        self._collection.document(event_id).update(
            {
                "status": EventStatus.FAILED.value,
                "error_message": error_message,
                "updated_at": utc_now_iso(),
            }
        )

    def annotate_event(self, event_id: str, encrypted_note: str) -> None:
        """Attach or update an encrypted audit annotation on an existing event."""
        doc_ref = self._collection.document(event_id)
        if not doc_ref.get().exists:
            raise KeyError(f"Event '{event_id}' not found in Firestore ledger.")
        doc_ref.update(
            {
                "encrypted_audit_note": encrypted_note,
                "updated_at": utc_now_iso(),
            }
        )

    def query_events(
        self,
        status: EventStatus | None = None,
        env: str | None = None,
        limit: int = 25,
    ) -> list[PipelineEvent]:
        """Query recent ledger records filtered by optional status and environment."""
        query = self._collection
        if status is not None:
            query = query.where("status", "==", status.value)
        if env is not None:
            query = query.where("env", "==", env)

        events = [PipelineEvent.from_dict(doc.to_dict()) for doc in query.limit(limit).stream()]
        events.sort(key=lambda item: item.created_at, reverse=True)
        return events

    def purge_events(self, status: EventStatus | None = None) -> int:
        """Delete test records optionally filtered by status; returns deleted count."""
        query = self._collection
        if status is not None:
            query = query.where("status", "==", status.value)
        deleted = 0
        for doc in query.stream():
            doc.reference.delete()
            deleted += 1
        return deleted
