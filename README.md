# GCP Cloud Engineering & Python Automation Pipeline

An end-to-end, event-driven cloud automation project built with **Python (`3.10+`)** and the official **Google Cloud SDKs**, demonstrating production Infrastructure & SRE engineering across **Cloud Storage**, **Pub/Sub**, **Firestore**, **Secret Manager**, and **Cloud KMS** — with 100% offline local verification via Docker Compose emulators.

---

## Architecture Overview

### Topology View
![GCP Cloud Engineering and Python Automation Pipeline Topology](./docs/architecture-drawio-style.png)

### Detailed Component View
![GCP Cloud Engineering and Python Automation Pipeline Architecture](./docs/architecture.png)

---

## Repository Structure

```text
gcp-cloud-ops-pipeline/
├── .env.example                            # Environment template (LOCAL_EMULATOR_MODE=true by default)
├── .gitattributes                          # Enforce consistent LF line endings across OSes
├── .gitignore                              # Ignore .venv, caches, .env, and local credential files
├── docker-compose.yml                      # Local GCS (fake-gcs-server), Pub/Sub, and Firestore emulators
├── pyproject.toml                          # Package metadata, gcp-ops CLI entrypoint, and pytest config
├── requirements.txt                        # Runtime dependencies (GCP SDKs, cryptography, click)
├── requirements-dev.txt                    # Development & test dependencies (pytest)
├── README.md                               # Architecture diagram, repository tree, setup, and CLI guide
├── spec.md                                 # Functional specification for all four pipeline modules
├── docs/
│   ├── architecture.png                    # Detailed event-driven GCP component architecture diagram
│   ├── architecture.svg                    # Editable vector source for the detailed diagram
│   ├── architecture-drawio-style.png       # Topology / icon-flow architecture diagram
│   └── architecture-drawio-style.svg       # Editable vector source for the topology diagram
├── samples/
│   ├── release-manifest-v1.json            # Sample JSON artifact for ingestion & checksum verification
│   └── compliance-audit-bundle.txt         # Sample text artifact demonstrating metadata & KMS encryption
├── src/
│   └── gcp_ops_pipeline/
│       ├── __init__.py                     # Package version metadata
│       ├── config.py                       # Typed PipelineConfig for emulator and live GCP modes
│       ├── logging_utils.py                # Structured JSON logger with correlation fields
│       ├── models.py                       # EventStatus enum, PipelineEvent, and Pub/Sub message models
│       ├── security.py                     # Secret Manager & Cloud KMS clients + local AES-GCM adapters
│       ├── storage_client.py               # GCS bucket governance, SHA-256 metadata uploads & archiving
│       ├── pubsub_client.py                # Topic, pull subscription, Dead-Letter Topic & ack/nack worker
│       ├── ledger.py                       # Firestore @transactional state ledger & audit queries
│       ├── pipeline.py                     # Orchestration service (bootstrap, ingest, worker, audit)
│       └── cli.py                          # Unified gcp-ops CLI entrypoint
└── tests/
    ├── conftest.py                         # Shared fixtures & protocol-faithful local emulator doubles
    ├── test_security.py                    # KMS round-trips, AAD tamper checks & Secret Manager rotation
    ├── test_storage.py                     # Bucket governance, x-goog-meta-* headers, copy & signed URL guard
    ├── test_pubsub.py                      # Publish/ack flow & poison-pill Dead-Letter Topic routing
    ├── test_ledger.py                      # Transactional INGESTED->PROCESSING lock, queries & purge
    └── test_cli_e2e.py                     # Full CLI & PipelineService end-to-end tests
```

---

## Core Capabilities

### 1. Security Bootstrap (`Secret Manager` + `Cloud KMS`)
- **Zero Hardcoded Secrets (`src/gcp_ops_pipeline/security.py`):** Retrieves runtime credentials via `google-cloud-secret-manager` (`latest` or pinned versions), with helpers to create secrets, add versions, and disable rotated versions.
- **Field-Level Cryptographic Protection:** Uses Cloud KMS (`projects/{project}/locations/{loc}/keyRings/{ring}/cryptoKeys/{key}`) to encrypt sensitive classification labels and audit notes with `event_id` bound as Additional Authenticated Data (AAD) before persisting to Firestore or Pub/Sub.
- **Zero-Billing Local Adapters:** Automatically swaps in `LocalSecretsClient` and `LocalKmsClient` (AES-256-GCM via `cryptography`) when `LOCAL_EMULATOR_MODE=true`.

### 2. Cloud Storage Automation (`google-cloud-storage`)
- **Bucket Governance (`src/gcp_ops_pipeline/storage_client.py`):** Ensures staging (`ops-artifact-staging`) and archive (`ops-artifact-processed`) buckets exist with uniform bucket-level access, object versioning, and lifecycle expiry rules.
- **Metadata & Archiving:** Computes SHA-256 digests, attaches custom `x-goog-meta-*` headers (`uploaded-by`, `sha256`, `env`, `event-id`), copies verified objects to archive, supports prefix listing, and generates V4 Signed URLs in live GCP mode.

### 3. Event-Driven Messaging (`google-cloud-pubsub`)
- **Topology & Dead-Letter Queue (`src/gcp_ops_pipeline/pubsub_client.py`):** Provisions the primary topic (`artifact-ingested-events`), pull subscription (`artifact-worker-sub`), and a Dead-Letter Topic (`artifact-ingested-dlt`) after configurable delivery attempts.
- **At-Least-Once Worker Semantics:** Calls `ack()` only after durable Firestore persistence and GCS archival succeed; transient exceptions trigger `nack()` (`modify_ack_deadline=0`) for safe retry or DLT routing.

### 4. Stateful Audit Ledger (`google-cloud-firestore`)
- **Idempotent State Machine (`src/gcp_ops_pipeline/ledger.py`):** Tracks every job in `pipeline_events` keyed by `event_id` across `INGESTED` → `PROCESSING` → `COMPLETED` | `FAILED`.
- **Atomic Concurrency Lock:** Uses `@firestore.transactional` in `claim_for_processing()` so duplicate Pub/Sub deliveries or competing workers never double-process an event.

---

## Tech Stack

| Component | Tools & Standards |
| :--- | :--- |
| **Language & CLI** | Python `3.10+`, `click`, `cryptography` |
| **GCP SDKs** | `google-cloud-storage`, `google-cloud-pubsub`, `google-cloud-firestore`, `google-cloud-secret-manager`, `google-cloud-kms`, `google-auth` |
| **Local Emulators** | Docker Compose (`fsouza/fake-gcs-server`, `gcloud` Pub/Sub & Firestore emulators) |
| **Testing & Observability** | `pytest`, structured single-line JSON logging |

---

## Quick Start

### Option A: 100% Local Offline Execution (Docker Compose Emulators)

1. **Create a virtual environment and install dependencies:**
   ```bash
   python -m venv .venv
   # Linux/macOS: source .venv/bin/activate
   # Windows PowerShell: .\.venv\Scripts\Activate.ps1
   pip install -e ".[dev]"
   ```

2. **Start the local GCS, Pub/Sub, and Firestore emulators:**
   ```bash
   cp .env.example .env
   docker compose up -d
   ```

3. **Run the end-to-end CLI workflow:**
   ```bash
   # 1. Initialize buckets, Pub/Sub topic/subscription/DLT, and baseline secret
   gcp-ops bootstrap

   # 2. Ingest a sample artifact (GCS upload + KMS encryption + Firestore INGESTED + Pub/Sub publish)
   gcp-ops ingest --file samples/release-manifest-v1.json --classification CONFIDENTIAL-INTERNAL

   # 3. Run the background worker to verify SHA-256, archive, mark COMPLETED, and ack()
   gcp-ops worker --once

   # 4. Query Firestore and decrypt KMS-protected audit fields
   gcp-ops audit --status COMPLETED
   ```

4. **Tear down emulators when finished:**
   ```bash
   docker compose down
   ```

### Option B: Live GCP Execution (Application Default Credentials)
```bash
gcloud auth application-default login
export LOCAL_EMULATOR_MODE=false
export GCP_PROJECT_ID="your-gcp-project-id"
export GCP_LOCATION="us-central1"

gcp-ops bootstrap
gcp-ops ingest --file samples/compliance-audit-bundle.txt
gcp-ops worker --once
gcp-ops audit --status COMPLETED
```

---

## Running the Test Suite

Run the full unit and end-to-end test suite offline with zero GCP credentials or billing:
```bash
pytest
```
The suite verifies:
- Cloud KMS AES-GCM encryption/decryption round-trips, unique nonces, and AAD tamper rejection
- Secret Manager version creation, retrieval (`latest` and pinned), and rotation/disabling
- GCS bucket governance, `x-goog-meta-*` metadata tagging, prefix listing, and archive copy
- Pub/Sub publish/ack flow, transient failure `nack()`, and Dead-Letter Topic poison-pill routing
- Firestore `@firestore.transactional` locking, duplicate-delivery idempotency, checksum-mismatch failure state, `audit`, `annotate`, and `purge`

---

## Roadmap
- [x] Functional specification ([`spec.md`](./spec.md)), architecture diagram ([`docs/architecture.png`](./docs/architecture.png)), and complete documentation
- [x] Secret Manager & Cloud KMS modules with offline AES-256-GCM adapters
- [x] Cloud Storage governance, custom metadata uploads, and archiving
- [x] Pub/Sub topic/subscription/DLT orchestration and ack/nack worker
- [x] Firestore `@transactional` state ledger, unified `gcp-ops` CLI, `docker-compose.yml`, and `pytest` suite
