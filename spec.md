# GCP Cloud Engineering & Python Automation Pipeline — Functional Specification

## 1. Purpose & High-Level Constraints
Build an end-to-end, event-driven cloud automation toolkit in **Python (`3.10+`)** that unifies core Google Cloud Platform (GCP) SDKs into a single cohesive SRE / Platform Engineering workflow:
1. **Google Cloud Storage (`google-cloud-storage`)** — Artifact ingestion, bucket governance, metadata tagging, and signed/lifecycle operations.
2. **Google Cloud Pub/Sub (`google-cloud-pubsub`)** — Asynchronous event decoupling between ingestion producers and background worker consumers.
3. **Google Cloud Firestore (`google-cloud-firestore`)** — Stateful audit ledger, job tracking, and queryable operational metadata.
4. **Google Secret Manager (`google-cloud-secret-manager`) & Cloud KMS (`google-cloud-kms`)** — Runtime secret retrieval (zero hardcoded credentials) and envelope/field-level cryptographic encryption for sensitive payload attributes.

- **Local-First & Zero-Billing Verification Constraint:**
  - The entire pipeline must run **both** against live GCP projects (via Application Default Credentials) **and** 100% offline/locally via Docker Compose using official GCP emulators (`PUBSUB_EMULATOR_HOST`, `FIRESTORE_EMULATOR_HOST`, and a local GCS emulator such as `fsouza/fake-gcs-server`), with clean fallback/mock adapters for Secret Manager and Cloud KMS when running in local emulator mode.
- **Code Quality & Security Standards:**
  - Never hardcode API keys, service account JSON files, or secrets in code or git-tracked configs.
  - Use idempotent operations, explicit retry/timeout handling, structured logging, and clean separation between GCP client wrappers and business logic.
- **Agent Autonomy:**
  - Package/directory layout, CLI interface (`argparse`/`typer`/`click`), Docker Compose service definitions, sample payloads, and implementation sequence are left to the coding agent (Antigravity) to design cleanly and idiomatically.

---

## 2. Core Functional Requirements

### 2.1 Module 1: GCP SDK Foundation & Security Bootstrap (`Secret Manager` + `Cloud KMS`)
1. **Configuration & Secret Retrieval:**
   - Loads runtime configuration (e.g., webhook signing secret or external API token) dynamically from **Google Secret Manager** (`access_secret_version` targeting `latest` or pinned version) rather than plain `.env` secrets in production mode.
   - Includes a Secret Manager management helper supporting secret creation, adding new secret versions, and rotating/disabling old versions.
2. **Cryptographic Protection (`Cloud KMS`):**
   - Implements symmetric encryption (`encrypt`) and decryption (`decrypt`) helpers using a Cloud KMS CryptoKey (`projects/{project}/locations/{loc}/keyRings/{ring}/cryptoKeys/{key}`) to protect sensitive fields (e.g., PII, compliance checksums, or sensitive audit notes) before persisting them to Firestore or Cloud Storage.
   - Provides a deterministic local KMS provider fallback (e.g., symmetric Fernet/AES-GCM key derived locally) when `LOCAL_EMULATOR_MODE=true` so tests run without live GCP KMS billing.

### 2.2 Module 2: Cloud Storage Automation (`google-cloud-storage`)
1. **Bucket Provisioning & Governance:**
   - Ensures target ingestion and archive buckets exist, configuring uniform bucket-level access, object versioning, and lifecycle rules (e.g., transitioning or expiring temporary objects after N days).
2. **Object Lifecycle Operations:**
   - Uploads files/artifacts with custom metadata headers (`x-goog-meta-uploaded-by`, `x-goog-meta-sha256`, `x-goog-meta-env`).
   - Lists, filters by prefix, downloads, copies between staging and processed buckets, and generates time-limited V4 Signed URLs (when running with service account credentials).

### 2.3 Module 3: Event-Driven Messaging (`google-cloud-pubsub`)
1. **Topic & Subscription Management:**
   - Programmatically creates and verifies a primary events topic (e.g., `artifact-ingested-events`), a pull subscription (e.g., `artifact-worker-sub`), and a Dead-Letter Topic (DLT) policy for poison-pill messages after max delivery attempts.
2. **Publisher & Subscriber Worker:**
   - **Publisher:** Emits structured JSON event messages (`event_id`, `bucket`, `object_name`, `sha256`, `timestamp`, `encrypted_classification`) whenever an artifact is ingested into Cloud Storage.
   - **Subscriber Worker:** Pulls messages asynchronously (`streaming_pull` or synchronous `pull` batch mode for deterministic CLI execution), processes each event idempotently, updates Firestore state, and calls `message.ack()` only after durable persistence succeeds (calling `message.nack()` on transient failures).

### 2.4 Module 4: Stateful Audit & Metadata Ledger (`google-cloud-firestore`)
1. **Collection & Document Schema:**
   - Stores job/artifact lifecycle records in a `pipeline_events` Firestore collection keyed by `event_id` (enforcing idempotency if Pub/Sub redelivers a message).
   - Tracks state transitions (`INGESTED` → `PROCESSING` → `COMPLETED` | `FAILED`), object metadata, KMS-encrypted sensitive notes, and processing timestamps.
2. **CRUD, Atomic Transactions & Queries:**
   - Uses a Firestore transaction (`@firestore.transactional`) when transitioning a job from `INGESTED` to `PROCESSING` so concurrent workers never double-process the same event.
   - Provides CLI query commands to list recent events filtered by status (`COMPLETED`, `FAILED`) or environment, update annotations, and purge test records.

---

## 3. End-to-End CLI Workflow & Verification Criteria
1. **Unified CLI Entrypoint:**
   - Exposes subcommands (or modular scripts) covering:
     - `bootstrap`: Initializes buckets, Pub/Sub topics/subscriptions, and sample secrets.
     - `ingest --file <path>`: Computes SHA-256 checksum, encrypts sensitive metadata via KMS, uploads object to GCS, records `INGESTED` state in Firestore, and publishes an event to Pub/Sub.
     - `worker --once` (or continuous mode): Consumes pending Pub/Sub messages, verifies object checksum in GCS, transitions Firestore status via transaction to `COMPLETED`, and acknowledges the message.
     - `audit --status <STATUS>`: Queries Firestore and displays decrypted audit summaries in the terminal.
2. **Testing & Local Verification:**
   - Includes a `docker-compose.yml` spinning up local GCS, Pub/Sub, and Firestore emulators so the entire end-to-end pipeline runs locally with zero GCP costs.
   - `pytest` unit and integration tests verify KMS encryption/decryption round-trips, GCS upload/metadata handling, Pub/Sub publish/ack flow, and Firestore transactional state transitions.