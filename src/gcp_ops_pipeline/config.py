"""Typed configuration for live GCP and local emulator execution modes."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _parse_bool(value: str | None, default: bool = False) -> bool:
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class PipelineConfig:
    """Runtime settings loaded from environment variables."""

    project_id: str
    location: str
    local_emulator_mode: bool
    storage_emulator_host: str | None
    pubsub_emulator_host: str | None
    firestore_emulator_host: str | None
    staging_bucket: str
    archive_bucket: str
    archive_after_days: int
    pubsub_topic_id: str
    pubsub_subscription_id: str
    pubsub_dlt_topic_id: str
    pubsub_dlt_subscription_id: str
    pubsub_max_delivery_attempts: int
    firestore_collection: str
    secret_webhook_id: str
    kms_key_ring: str
    kms_crypto_key: str
    local_kms_passphrase: str
    app_env: str
    uploaded_by: str

    @property
    def kms_key_name(self) -> str:
        """Full Cloud KMS CryptoKey resource path."""
        return (
            f"projects/{self.project_id}/locations/{self.location}"
            f"/keyRings/{self.kms_key_ring}/cryptoKeys/{self.kms_crypto_key}"
        )

    @classmethod
    def from_env(cls) -> PipelineConfig:
        """Build configuration from environment variables with safe defaults."""
        local_mode = _parse_bool(os.getenv("LOCAL_EMULATOR_MODE"), default=True)
        storage_host = os.getenv(
            "STORAGE_EMULATOR_HOST",
            "http://localhost:4443" if local_mode else None,
        )
        pubsub_host = os.getenv(
            "PUBSUB_EMULATOR_HOST",
            "localhost:8085" if local_mode else None,
        )
        firestore_host = os.getenv(
            "FIRESTORE_EMULATOR_HOST",
            "localhost:8080" if local_mode else None,
        )

        # Ensure GCP SDKs detect emulator endpoints automatically when local_mode is active.
        if local_mode:
            if pubsub_host and not os.getenv("PUBSUB_EMULATOR_HOST"):
                os.environ["PUBSUB_EMULATOR_HOST"] = pubsub_host
            if firestore_host and not os.getenv("FIRESTORE_EMULATOR_HOST"):
                os.environ["FIRESTORE_EMULATOR_HOST"] = firestore_host
            if storage_host and not os.getenv("STORAGE_EMULATOR_HOST"):
                os.environ["STORAGE_EMULATOR_HOST"] = storage_host

        return cls(
            project_id=os.getenv("GCP_PROJECT_ID", "local-ops-project"),
            location=os.getenv("GCP_LOCATION", "us-central1"),
            local_emulator_mode=local_mode,
            storage_emulator_host=storage_host,
            pubsub_emulator_host=pubsub_host,
            firestore_emulator_host=firestore_host,
            staging_bucket=os.getenv("GCS_STAGING_BUCKET", "ops-artifact-staging"),
            archive_bucket=os.getenv("GCS_ARCHIVE_BUCKET", "ops-artifact-processed"),
            archive_after_days=int(os.getenv("GCS_ARCHIVE_AFTER_DAYS", "30")),
            pubsub_topic_id=os.getenv("PUBSUB_TOPIC_ID", "artifact-ingested-events"),
            pubsub_subscription_id=os.getenv("PUBSUB_SUBSCRIPTION_ID", "artifact-worker-sub"),
            pubsub_dlt_topic_id=os.getenv("PUBSUB_DLT_TOPIC_ID", "artifact-ingested-dlt"),
            pubsub_dlt_subscription_id=os.getenv(
                "PUBSUB_DLT_SUBSCRIPTION_ID", "artifact-ingested-dlt-sub"
            ),
            pubsub_max_delivery_attempts=int(os.getenv("PUBSUB_MAX_DELIVERY_ATTEMPTS", "5")),
            firestore_collection=os.getenv("FIRESTORE_COLLECTION", "pipeline_events"),
            secret_webhook_id=os.getenv("SECRET_WEBHOOK_ID", "pipeline-webhook-signing-key"),
            kms_key_ring=os.getenv("KMS_KEY_RING", "ops-pipeline-ring"),
            kms_crypto_key=os.getenv("KMS_CRYPTO_KEY", "artifact-metadata-key"),
            local_kms_passphrase=os.getenv(
                "LOCAL_KMS_PASSPHRASE", "local-dev-only-deterministic-key"
            ),
            app_env=os.getenv("APP_ENV", "local"),
            uploaded_by=os.getenv("UPLOADED_BY", "sre-automation-cli"),
        )
