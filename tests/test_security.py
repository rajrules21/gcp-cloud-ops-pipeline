"""Unit tests for Cloud KMS symmetric encryption and Secret Manager adapters."""

from __future__ import annotations

import pytest
from cryptography.exceptions import InvalidTag

from gcp_ops_pipeline.security import LocalKmsClient, LocalSecretsClient


def test_kms_encrypt_decrypt_roundtrip_with_aad() -> None:
    kms = LocalKmsClient(passphrase="unit-test-key")
    plaintext = "CONFIDENTIAL-PII-TIER-1"
    aad = "evt-12345"

    ciphertext = kms.encrypt(plaintext, aad=aad)
    assert ciphertext != plaintext
    assert kms.decrypt(ciphertext, aad=aad) == plaintext


def test_kms_uses_unique_nonces_and_rejects_wrong_aad() -> None:
    kms = LocalKmsClient(passphrase="unit-test-key")
    c1 = kms.encrypt("secret-note", aad="evt-1")
    c2 = kms.encrypt("secret-note", aad="evt-1")
    assert c1 != c2

    with pytest.raises(InvalidTag):
        kms.decrypt(c1, aad="evt-tampered")


def test_kms_rejects_different_passphrase() -> None:
    kms_a = LocalKmsClient(passphrase="key-alpha")
    kms_b = LocalKmsClient(passphrase="key-beta")
    ciphertext = kms_a.encrypt("sensitive-payload")

    with pytest.raises(InvalidTag):
        kms_b.decrypt(ciphertext)


def test_local_secret_manager_versioning_and_rotation() -> None:
    secrets = LocalSecretsClient()
    secrets.ensure_secret("webhook-key")
    secrets.add_secret_version("webhook-key", "token-v1")
    secrets.add_secret_version("webhook-key", "token-v2")

    assert secrets.access_secret_version("webhook-key", version="1") == "token-v1"
    assert secrets.access_secret_version("webhook-key", version="latest") == "token-v2"

    secrets.disable_secret_version("webhook-key", version="1")
    with pytest.raises(RuntimeError, match="disabled"):
        secrets.access_secret_version("webhook-key", version="1")

    assert secrets.access_secret_version("webhook-key", version="latest") == "token-v2"
