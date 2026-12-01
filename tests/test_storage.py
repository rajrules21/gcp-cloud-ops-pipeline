"""Tests for GCS bucket governance, custom metadata uploads, listing, and archiving."""

from __future__ import annotations

from pathlib import Path

import pytest

from gcp_ops_pipeline.config import PipelineConfig
from gcp_ops_pipeline.storage_client import GcsStorageClient, compute_sha256_bytes


def test_gcs_bucket_governance_and_metadata_upload(
    pipeline_config: PipelineConfig,
    fake_gcs_client,
    tmp_path: Path,
) -> None:
    gcs = GcsStorageClient(pipeline_config, client=fake_gcs_client)
    staging = gcs.ensure_bucket(
        pipeline_config.staging_bucket,
        enable_versioning=True,
        expire_after_days=30,
    )
    gcs.ensure_bucket(pipeline_config.archive_bucket, enable_versioning=True)

    assert staging.iam_configuration.uniform_bucket_level_access_enabled is True
    assert staging.versioning_enabled is True
    assert staging.lifecycle_rules[0]["condition"]["age"] == 30

    sample_file = tmp_path / "release.json"
    content = b'{"service":"api","version":"1.0.0"}'
    sample_file.write_bytes(content)

    sha256, meta = gcs.upload_artifact(
        bucket_name=pipeline_config.staging_bucket,
        file_path=sample_file,
        object_name="test/release.json",
        uploaded_by="sre-bot",
        env="test",
    )

    assert sha256 == compute_sha256_bytes(content)
    assert meta == {"uploaded-by": "sre-bot", "sha256": sha256, "env": "test"}

    listed = gcs.list_objects(pipeline_config.staging_bucket, prefix="test/")
    assert len(listed) == 1
    assert listed[0].name == "test/release.json"
    assert listed[0].metadata["sha256"] == sha256

    archived_name = gcs.copy_to_archive(
        source_bucket=pipeline_config.staging_bucket,
        object_name="test/release.json",
        archive_bucket=pipeline_config.archive_bucket,
    )
    assert archived_name == "test/release.json"
    assert gcs.download_bytes(pipeline_config.archive_bucket, archived_name) == content


def test_signed_url_blocked_in_local_emulator_mode(
    pipeline_config: PipelineConfig, fake_gcs_client
) -> None:
    gcs = GcsStorageClient(pipeline_config, client=fake_gcs_client)
    with pytest.raises(RuntimeError, match="LOCAL_EMULATOR_MODE"):
        gcs.generate_signed_url(pipeline_config.archive_bucket, "obj.json")
