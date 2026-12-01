"""Domain models for artifacts, Pub/Sub events, and Firestore ledger entries."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any


class EventStatus(str, Enum):
    """Lifecycle states persisted in Firestore."""

    INGESTED = "INGESTED"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


def utc_now_iso() -> str:
    """Return an ISO-8601 UTC timestamp string."""
    return datetime.now(timezone.utc).isoformat()


@dataclass(frozen=True)
class IngestEventMessage:
    """Structured JSON event published to Pub/Sub upon artifact ingestion."""

    event_id: str
    bucket: str
    object_name: str
    sha256: str
    timestamp: str
    encrypted_classification: str
    env: str = "local"
    uploaded_by: str = "sre-automation-cli"

    def to_json_bytes(self) -> bytes:
        return json.dumps(asdict(self), sort_keys=True).encode("utf-8")

    @classmethod
    def from_json_bytes(cls, data: bytes) -> IngestEventMessage:
        payload = json.loads(data.decode("utf-8"))
        return cls(**payload)


@dataclass
class PipelineEvent:
    """Stateful ledger record stored in the Firestore `pipeline_events` collection."""

    event_id: str
    bucket: str
    object_name: str
    sha256: str
    env: str
    uploaded_by: str
    encrypted_classification: str
    status: EventStatus = EventStatus.INGESTED
    created_at: str = field(default_factory=utc_now_iso)
    updated_at: str = field(default_factory=utc_now_iso)
    archive_bucket: str | None = None
    archive_object: str | None = None
    encrypted_audit_note: str | None = None
    error_message: str | None = None

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["status"] = self.status.value
        return data

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PipelineEvent:
        normalized = dict(data)
        normalized["status"] = EventStatus(normalized["status"])
        return cls(**normalized)


@dataclass(frozen=True)
class ArtifactObjectInfo:
    """Summary metadata returned when listing or inspecting GCS objects."""

    bucket: str
    name: str
    size: int
    metadata: dict[str, str]
