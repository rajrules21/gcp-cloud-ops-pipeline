"""Google Cloud Storage automation client with emulator support."""

from __future__ import annotations

import hashlib
import logging
from datetime import timedelta
from pathlib import Path

from google.auth.credentials import AnonymousCredentials
from google.cloud import storage
from google.cloud.exceptions import Conflict, NotFound

from .config import PipelineConfig
from .logging_utils import get_logger, log_event
from .models import ArtifactObjectInfo


def compute_sha256_bytes(data: bytes) -> str:
    """Return hex-encoded SHA-256 digest for byte payloads."""
    return hashlib.sha256(data).hexdigest()


def compute_sha256_file(file_path: Path) -> str:
    """Compute SHA-256 digest streamingly for a file."""
    hasher = hashlib.sha256()
    with file_path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


class GcsStorageClient:
    """Manages GCS buckets, governance policies, artifact uploads, and signed URLs."""

    def __init__(self, config: PipelineConfig, client: storage.Client | None = None) -> None:
        self._config = config
        self._logger = get_logger(__name__)
        if client is not None:
            self._client = client
        elif config.local_emulator_mode:
            # Pass AnonymousCredentials() so offline runs do not require ADC login
            client_options = (
                {"api_endpoint": config.storage_emulator_host}
                if config.storage_emulator_host
                else None
            )
            self._client = storage.Client(
                project=config.project_id,
                credentials=AnonymousCredentials(),
                client_options=client_options,
            )
        else:
            # Live GCP mode relies on Application Default Credentials (ADC)
            self._client = storage.Client(project=config.project_id)

    def ensure_bucket(
        self,
        bucket_name: str,
        enable_versioning: bool = True,
        expire_after_days: int | None = None,
    ) -> storage.Bucket:
        """Create a bucket if missing and apply uniform access, versioning, and lifecycle rules."""
        try:
            bucket = self._client.get_bucket(bucket_name)
        except NotFound:
            bucket = self._client.bucket(bucket_name)
            try:
                bucket = self._client.create_bucket(bucket, location=self._config.location)
            except Conflict:
                # Handle concurrent bootstrap creation races cleanly
                bucket = self._client.get_bucket(bucket_name)

        try:
            # Enforce centralized IAM instead of legacy object ACLs
            bucket.iam_configuration.uniform_bucket_level_access_enabled = True
            bucket.versioning_enabled = enable_versioning
            if expire_after_days is not None:
                # Automatically expire temporary staging objects after N days to bound costs
                bucket.lifecycle_rules = [
                    {
                        "action": {"type": "Delete"},
                        "condition": {"age": expire_after_days},
                    }
                ]
            bucket.patch()
        except Exception as exc:
            # Some local emulators (e.g., fake-gcs-server) do not implement all bucket patch fields.
            if self._config.local_emulator_mode:
                log_event(
                    self._logger,
                    logging.WARNING,
                    "Skipping unsupported bucket governance patch in emulator mode",
                    bucket=bucket_name,
                    error=str(exc),
                )
            else:
                raise

        return bucket

    def upload_artifact(
        self,
        bucket_name: str,
        file_path: Path,
        object_name: str,
        uploaded_by: str,
        env: str,
        extra_metadata: dict[str, str] | None = None,
    ) -> tuple[str, dict[str, str]]:
        """Upload a local artifact with SHA-256 and custom x-goog-meta-* headers."""
        payload = file_path.read_bytes()
        sha256 = compute_sha256_bytes(payload)

        # google-cloud-storage maps blob.metadata keys to x-goog-meta-<key> headers.
        metadata: dict[str, str] = {
            "uploaded-by": uploaded_by,
            "sha256": sha256,
            "env": env,
        }
        if extra_metadata:
            metadata.update(extra_metadata)

        bucket = self._client.bucket(bucket_name)
        blob = bucket.blob(object_name)
        blob.metadata = metadata
        blob.upload_from_string(payload, content_type="application/octet-stream")
        return sha256, metadata

    def download_bytes(self, bucket_name: str, object_name: str) -> bytes:
        """Download object contents as bytes."""
        bucket = self._client.bucket(bucket_name)
        blob = bucket.blob(object_name)
        return blob.download_as_bytes()

    def list_objects(
        self, bucket_name: str, prefix: str | None = None
    ) -> list[ArtifactObjectInfo]:
        """List objects in a bucket filtered by optional prefix."""
        blobs = self._client.list_blobs(bucket_name, prefix=prefix)
        results: list[ArtifactObjectInfo] = []
        for blob in blobs:
            results.append(
                ArtifactObjectInfo(
                    bucket=bucket_name,
                    name=blob.name,
                    size=int(blob.size or 0),
                    metadata=dict(blob.metadata or {}),
                )
            )
        return results

    def copy_to_archive(
        self,
        source_bucket: str,
        object_name: str,
        archive_bucket: str,
        destination_name: str | None = None,
    ) -> str:
        """Copy a verified artifact from staging to the processed archive bucket."""
        src_bucket = self._client.bucket(source_bucket)
        src_blob = src_bucket.blob(object_name)
        dst_bucket = self._client.bucket(archive_bucket)
        target_name = destination_name or object_name
        src_bucket.copy_blob(src_blob, dst_bucket, target_name)
        return target_name

    def generate_signed_url(
        self,
        bucket_name: str,
        object_name: str,
        expiration_minutes: int = 15,
    ) -> str:
        """Generate a V4 Signed URL when running with signing credentials."""
        if self._config.local_emulator_mode:
            raise RuntimeError(
                "V4 Signed URLs require service account signing credentials and are disabled in LOCAL_EMULATOR_MODE."
            )
        bucket = self._client.bucket(bucket_name)
        blob = bucket.blob(object_name)
        return blob.generate_signed_url(
            version="v4",
            expiration=timedelta(minutes=expiration_minutes),
            method="GET",
        )
