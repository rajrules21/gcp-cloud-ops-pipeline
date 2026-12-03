"""Secret Manager and Cloud KMS integrations with offline local adapters."""

from __future__ import annotations

import base64
import hashlib
import os
from dataclasses import dataclass
from typing import Protocol

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from .config import PipelineConfig


class SecretsProvider(Protocol):
    """Interface for runtime secret retrieval and rotation."""

    def ensure_secret(self, secret_id: str) -> str: ...
    def add_secret_version(self, secret_id: str, payload: str) -> str: ...
    def access_secret_version(self, secret_id: str, version: str = "latest") -> str: ...
    def disable_secret_version(self, secret_id: str, version: str) -> None: ...


class KmsProvider(Protocol):
    """Interface for symmetric field-level encryption and decryption."""

    def encrypt(self, plaintext: str, aad: str | None = None) -> str: ...
    def decrypt(self, ciphertext_b64: str, aad: str | None = None) -> str: ...


@dataclass
class _LocalSecretVersion:
    version_id: str
    payload: str
    enabled: bool = True


class LocalSecretsClient:
    """In-memory versioned Secret Manager adapter for offline emulator mode."""

    def __init__(self) -> None:
        self._secrets: dict[str, list[_LocalSecretVersion]] = {}

    def ensure_secret(self, secret_id: str) -> str:
        self._secrets.setdefault(secret_id, [])
        return f"projects/local/secrets/{secret_id}"

    def add_secret_version(self, secret_id: str, payload: str) -> str:
        self.ensure_secret(secret_id)
        versions = self._secrets[secret_id]
        version_id = str(len(versions) + 1)
        versions.append(_LocalSecretVersion(version_id=version_id, payload=payload, enabled=True))
        return f"projects/local/secrets/{secret_id}/versions/{version_id}"

    def access_secret_version(self, secret_id: str, version: str = "latest") -> str:
        versions = self._secrets.get(secret_id)
        if not versions:
            raise KeyError(f"Secret '{secret_id}' does not exist or has no versions.")
        # "latest" resolves to the newest version that has not been disabled via rotation
        if version == "latest":
            for item in reversed(versions):
                if item.enabled:
                    return item.payload
            raise RuntimeError(f"Secret '{secret_id}' has no enabled versions.")

        for item in versions:
            if item.version_id == version:
                if not item.enabled:
                    raise RuntimeError(f"Secret '{secret_id}' version '{version}' is disabled.")
                return item.payload
        raise KeyError(f"Secret '{secret_id}' version '{version}' not found.")

    def disable_secret_version(self, secret_id: str, version: str) -> None:
        versions = self._secrets.get(secret_id, [])
        for item in versions:
            if item.version_id == version:
                item.enabled = False
                return
        raise KeyError(f"Secret '{secret_id}' version '{version}' not found.")


class GcpSecretManagerClient:
    """Google Cloud Secret Manager client for live GCP execution."""

    def __init__(self, project_id: str) -> None:
        from google.cloud import secretmanager

        self._project_id = project_id
        self._client = secretmanager.SecretManagerServiceClient()

    def ensure_secret(self, secret_id: str) -> str:
        parent = f"projects/{self._project_id}"
        name = f"{parent}/secrets/{secret_id}"
        try:
            self._client.get_secret(request={"name": name})
            return name
        except Exception:
            # Create an automatically replicated secret container if it does not exist yet
            created = self._client.create_secret(
                request={
                    "parent": parent,
                    "secret_id": secret_id,
                    "secret": {"replication": {"automatic": {}}},
                }
            )
            return created.name

    def add_secret_version(self, secret_id: str, payload: str) -> str:
        parent = self.ensure_secret(secret_id)
        response = self._client.add_secret_version(
            request={
                "parent": parent,
                "payload": {"data": payload.encode("utf-8")},
            }
        )
        return response.name

    def access_secret_version(self, secret_id: str, version: str = "latest") -> str:
        name = f"projects/{self._project_id}/secrets/{secret_id}/versions/{version}"
        response = self._client.access_secret_version(request={"name": name})
        return response.payload.data.decode("utf-8")

    def disable_secret_version(self, secret_id: str, version: str) -> None:
        name = f"projects/{self._project_id}/secrets/{secret_id}/versions/{version}"
        self._client.disable_secret_version(request={"name": name})


class LocalKmsClient:
    """Deterministic AES-256-GCM KMS adapter for zero-billing local runs."""

    _NONCE_BYTES = 12

    def __init__(self, passphrase: str) -> None:
        # Derive a fixed 256-bit symmetric key from the local dev passphrase
        self._key = hashlib.sha256(passphrase.encode("utf-8")).digest()
        self._aesgcm = AESGCM(self._key)

    def encrypt(self, plaintext: str, aad: str | None = None) -> str:
        # Fresh 96-bit CSPRNG nonce per encryption prevents nonce-reuse vulnerabilities
        nonce = os.urandom(self._NONCE_BYTES)
        # Bind optional AAD (e.g., event_id) so ciphertext cannot be transplanted across records
        aad_bytes = aad.encode("utf-8") if aad else None
        ciphertext = self._aesgcm.encrypt(nonce, plaintext.encode("utf-8"), aad_bytes)
        return base64.b64encode(nonce + ciphertext).decode("ascii")

    def decrypt(self, ciphertext_b64: str, aad: str | None = None) -> str:
        raw = base64.b64decode(ciphertext_b64.encode("ascii"))
        if len(raw) <= self._NONCE_BYTES:
            raise ValueError("Invalid encrypted payload length.")
        # Split the prepended 12-byte nonce from the authenticated ciphertext+tag
        nonce, ciphertext = raw[: self._NONCE_BYTES], raw[self._NONCE_BYTES :]
        aad_bytes = aad.encode("utf-8") if aad else None
        plaintext = self._aesgcm.decrypt(nonce, ciphertext, aad_bytes)
        return plaintext.decode("utf-8")


class GcpKmsClient:
    """Google Cloud KMS symmetric encrypt/decrypt client."""

    def __init__(self, key_name: str) -> None:
        from google.cloud import kms

        self._key_name = key_name
        self._client = kms.KeyManagementServiceClient()

    def encrypt(self, plaintext: str, aad: str | None = None) -> str:
        request = {
            "name": self._key_name,
            "plaintext": plaintext.encode("utf-8"),
        }
        if aad:
            request["additional_authenticated_data"] = aad.encode("utf-8")
        response = self._client.encrypt(request=request)
        return base64.b64encode(response.ciphertext).decode("ascii")

    def decrypt(self, ciphertext_b64: str, aad: str | None = None) -> str:
        request = {
            "name": self._key_name,
            "ciphertext": base64.b64decode(ciphertext_b64.encode("ascii")),
        }
        if aad:
            request["additional_authenticated_data"] = aad.encode("utf-8")
        response = self._client.decrypt(request=request)
        return response.plaintext.decode("utf-8")


def build_secrets_provider(config: PipelineConfig) -> SecretsProvider:
    """Instantiate the appropriate Secret Manager provider for the active mode."""
    if config.local_emulator_mode:
        return LocalSecretsClient()
    return GcpSecretManagerClient(project_id=config.project_id)


def build_kms_provider(config: PipelineConfig) -> KmsProvider:
    """Instantiate the appropriate Cloud KMS provider for the active mode."""
    if config.local_emulator_mode:
        return LocalKmsClient(passphrase=config.local_kms_passphrase)
    return GcpKmsClient(key_name=config.kms_key_name)
