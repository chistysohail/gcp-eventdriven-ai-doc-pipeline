# Architecture & Interview Notes

This document summarizes key engineering trade-offs, security boundaries, FinOps controls, and failure-handling mechanics in `gcp-eventdriven-ai-doc-pipeline`.

---

## 1. Architecture Trade-Offs

### The "Deterministic Sandwich" Pattern vs. All-LLM Pipelines
- **Problem**: Industrial SCADA environments emit high-frequency structured JSON telemetry alongside sporadic unstructured inspection photos (PNG/JPEG) and maintenance PDFs. Sending every JSON telemetry file through a multimodal LLM wastes money, adds 300–900ms tail latency, and introduces unnecessary non-determinism on simple threshold checks.
- **Design**:
  1. **Bottom Deterministic Layer**: Structured `application/json` payloads route through classic threshold rules (`bearing_temp_c`, `vibration_mm_s`, `suction_pressure_bar`), bypassing Gemini completely (`processing_path="deterministic_prefilter"`, `tokens=0`, `$0.00`, `<5ms`).
  2. **Middle Multimodal AI Layer**: Only unstructured artifacts (`image/png`, `image/jpeg`, `application/pdf`) invoke **Gemini 3.5 Flash Lite** (`gemini-3.5-flash-lite`) after fast binary signature validation (`%PDF-` + `%%EOF`, PNG/JPEG magic bytes).
  3. **Top Deterministic Guardrail Layer**: LLM outputs must pass strict Pydantic v2 JSON Schema validation (`TriageReport`, `extra="forbid"`, `ot_write_policy="read_only"`, `confidence ∈ [0, 1]`) before any downstream write or Pub/Sub publish occurs.

### Direct-to-GCS V4 Signed PUT URLs vs. Proxying Bytes Through Service A
- **Choice**: Service A (`.NET 10` Minimal API) validates metadata and issues a 5-minute GCS V4 Signed PUT URL targeting `incoming/{asset_id}/{filename}`.
- **Why**: Keeps Cloud Run memory/bandwidth flat regardless of PDF/image payload size, avoids Cloud Run 32 MiB HTTP/1.1 request limits, and enforces `Content-Type` + `x-goog-content-length-range` cryptographically at the GCS edge.
- **Async Distributed Tracing**: Because GCS upload + `OBJECT_FINALIZE` + Pub/Sub decouple HTTP ingress from worker execution, Service A signs `x-goog-meta-traceparent` into the V4 URL headers. Service B extracts it from GCS object metadata and creates an OpenTelemetry **Span Link** (`opentelemetry.trace.Link`), preserving end-to-end trace visibility without stretching a single synchronous parent span across async queue delays.

### Prefix-Scoped GCS Notifications (`incoming/`)
- `google_storage_notification` filters strictly on `object_name_prefix = "incoming/"`.
- Writing validated JSON outputs to `processed/` or copying bad files to `quarantine/` in the same bucket can **never** trigger infinite notification recursion.

### Ordered Downstream Delivery (`ordering_key = asset_id`)
- Summary triage events published to `scada-triage-completed` set `ordering_key = asset_id` so downstream dashboards, CMMS/work-order generators, or alerting engines process state transitions for `PUMP-042` in strict chronological order without globally serializing unrelated assets.

---

## 2. Security: IAM, Secret Manager, and OT Safety

### Least-Privilege Separation Between Service A and Service B
| Service Account | Purpose | Secret Manager Access | Key Permissions |
|---|---|---|---|
| `sa-dotnet-ingestion` | Service A (.NET 10 API) | **NONE (Zero)** | Self-only `roles/iam.serviceAccountTokenCreator` (for keyless IAM `signBlob`), `roles/storage.objectCreator` on artifacts bucket, `roles/datastore.user`, `roles/cloudtrace.agent` |
| `sa-python-ai-worker` | Service B (Python 3.12 Worker) | **Per-secret** `roles/secretmanager.secretAccessor` on `gemini-api-key` ONLY | `roles/storage.objectAdmin` on artifacts bucket, `roles/pubsub.subscriber` on worker + DLQ subs, `roles/pubsub.publisher` on `scada-triage-completed`, `roles/datastore.user`, `roles/cloudtrace.agent` |

### Keyless Signing & Secret Hygiene
- **Zero Static SA Keys**: Service A signs V4 URLs via IAM Credentials `signBlob` API using Cloud Run's attached service account identity—no JSON private keys ever exist on disk or in Secret Manager.
- **Zero Secrets in Terraform State**: `infra/terraform/secrets.tf` provisions ONLY the `google_secret_manager_secret` container. Secret versions are added out-of-band via `scripts/seed_secret.sh` (`gcloud secrets versions add ... --data-file=-`).
- **Startup Secret Caching**: Service B loads `gemini-api-key` **once at startup** and caches it in memory (`fetch_count == 1`), avoiding per-message Secret Manager API latency and cost.

### OT Read-Only Invariant (`ot_write_policy="read_only"`)
- Both services expose and enforce `ot_write_policy = "read_only"` at the API health surface and in the Pydantic `TriageReport` model (`Literal["read_only"]`). Even if a model hallucinates `"read_write"` or suggests automated PLC actuation, Pydantic rejects the payload immediately.

---

## 3. Failure Handling & Resilience

### At-Least-Once Pub/Sub Delivery & Firestore Idempotency Lock
- Pub/Sub guarantees at-least-once delivery; duplicate `OBJECT_FINALIZE` messages are expected in production.
- Before downloading bytes or invoking Gemini, Service B executes an atomic Firestore transaction keyed on the immutable tuple `SHA256(bucket :: object_name :: generation)`.
- If the document already exists with status `PROCESSING`, `COMPLETED`, or `QUARANTINED`, the worker calls `ack()` immediately with **0 Gemini calls and $0.00 FinOps cost**. If the same filename is overwritten later, GCS assigns a new `generation`, creating a distinct lock key so the updated artifact processes normally.

### Transient Errors vs. Poison Pills
- **Transient Errors** (`HTTP 429`, `503`, timeouts): Lock state transitions to `RETRYING` (so redelivery is NOT skipped as a duplicate) and the worker calls `message.nack()`, delegating exponential backoff (`10s` to `300s`) to Pub/Sub's `retry_policy`.
- **Poison Pills** (corrupt PDF missing `%PDF-`/`%%EOF`, unsupported MIME, repeated Pydantic schema failures): After `max_delivery_attempts = 5`, Pub/Sub forwards the message to `scada-artifacts-dlq`.
- **GCP DLQ IAM Gotcha (Explicitly Handled in `iam.tf`)**: GCP Pub/Sub silently fails to forward messages to a Dead-Letter Topic unless the Google-managed Pub/Sub Service Agent (`service-<PROJECT_NUMBER>@gcp-sa-pubsub.iam.gserviceaccount.com`) is granted **BOTH**:
  1. `roles/pubsub.publisher` on the Dead-Letter Topic (`scada-artifacts-dlq`), AND
  2. `roles/pubsub.subscriber` on the source subscription (`scada-artifacts-worker-sub`).
- **Quarantine Workflow**: `DLQQuarantineHandler` consumes `scada-artifacts-dlq-sub`, copies the bad object from `incoming/{asset_id}/{file}` to `quarantine/{asset_id}/{file}` for forensic inspection, updates Firestore `status = "QUARANTINED"`, and `ack()`s the DLQ message.

---

## 4. Cost Safety & FinOps Guardrails
- Cloud Run `max_instance_count` is capped at `2` (validated in `variables.tf`) and `deploy_cloud_run` defaults to `false`.
- GCS bucket enforces a 7-day lifecycle deletion rule (`object_ttl_days = 7`).
- Every processed job records exact token counts and USD cost (`gemini-3.5-flash-lite` pricing) in Firestore and the published summary event, making AI spend observable per asset and per processing path.
