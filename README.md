# GCP Event-Driven Multimodal AI Document & Telemetry Pipeline

An event-driven industrial SCADA artifact triage pipeline on Google Cloud implementing the **"Deterministic Sandwich"** architecture:

- **Service A (`.NET 10` Minimal API)** issues keyless 5-minute GCS V4 Signed PUT URLs via IAM `signBlob` (`incoming/{asset_id}/{filename}`), enforces MIME & size guardrails at the edge, stamps `x-goog-meta-traceparent` for async W3C trace linking, and has **ZERO Secret Manager access**.
- **Service B (`Python 3.12` Async Worker)** pulls `OBJECT_FINALIZE` notifications from Pub/Sub, caches `gemini-api-key` once at startup from Secret Manager, deduplicates via an atomic Firestore lock keyed on `(bucket, object_name, generation)`, bypasses Gemini completely for structured JSON telemetry (**$0.00, <5ms**), routes visual/PDF artifacts to **Gemini 3.5 Flash Lite** with strict Pydantic JSON Schema validation (`ot_write_policy="read_only"`), meters FinOps token cost, publishes ordered summaries (`ordering_key=asset_id`), and quarantines poison pills via Dead-Letter Queue (`max_delivery_attempts=5`).

---

## Architecture ("Deterministic Sandwich" Pattern)

```mermaid
flowchart LR
    Client["SCADA Edge / Inspector"] -->|1. POST /api/v1/uploads/sign| API["Service A: .NET 10 Minimal API\n(sa-dotnet-ingestion | ZERO Secret Access)"]
    API -->|2. IAM signBlob 5m V4 URL\n+ x-goog-meta-traceparent| Client
    API -.->|GET /api/v1/jobs/{job_id}| FS[("Firestore\nIdempotency Locks & Job Status")]

    Client -->|3. Direct PUT bytes| GCS_IN[("GCS Bucket\nincoming/{asset_id}/{file}")]
    GCS_IN -->|4. OBJECT_FINALIZE| ING_TOPIC[["Pub/Sub Topic\nscada-artifacts-ingest"]]
    ING_TOPIC --> WORKER_SUB[["Pull Sub\nscada-artifacts-worker-sub\n(backoff + DLQ max=5)"]]
    WORKER_SUB --> WORKER["Service B: Python 3.12 Async Worker\n(sa-python-ai-worker)"]

    SM[("Secret Manager\ngemini-api-key\n(loaded ONCE at startup)")] -->|per-secret accessor| WORKER
    WORKER <-->|Atomic lock:\nbucket+object+generation| FS

    subgraph Sandwich["Deterministic Sandwich Router"]
        direction TB
        ROUTE{"MIME Type?"}
        DET["Classic Deterministic Pre-Filter\n(bearing_temp_c, vibration_mm_s,\nsuction_pressure_bar)\n0 tokens | $0.00 | <5ms"]
        AI["Multimodal Gemini 3.5 Flash Lite\nStrict Pydantic TriageReport Schema\not_write_policy=read_only\nFinOps Metering + OTel Span Link"]
        ROUTE -->|application/json| DET
        ROUTE -->|image/png, image/jpeg, application/pdf| AI
    end

    WORKER --> ROUTE
    DET --> GCS_OUT[("GCS Bucket\nprocessed/{asset_id}/*.triage.json")]
    AI --> GCS_OUT
    DET --> OUT_TOPIC[["Pub/Sub Topic\nscada-triage-completed\n(ordering_key=asset_id)"]]
    AI --> OUT_TOPIC

    WORKER_SUB -.->|Poison pill after 5 attempts| DLQ_TOPIC[["Dead-Letter Topic\nscada-artifacts-dlq"]]
    DLQ_TOPIC --> DLQ_HANDLER["DLQ Quarantine Handler"]
    DLQ_HANDLER -->|Copy bad artifact| GCS_Q[("GCS Bucket\nquarantine/{asset_id}/{file}")]
    DLQ_HANDLER -->|status=QUARANTINED| FS
```

---

## Repository Layout

```text
.
├── src/
│   ├── dotnet-ingestion-api/      # Service A: .NET 10 Minimal API (V4 signBlob + Job status)
│   └── python-ai-worker/          # Service B: Python 3.12 Async Worker (Deterministic Sandwich + DLQ)
├── infra/terraform/               # Least-privilege GCP IaC (GCS, Pub/Sub, DLQ, IAM, Secrets, Firestore)
├── tests/
│   ├── IngestionApi.Tests/        # xUnit tests for V4 signing, MIME/size guards, traceparent
│   └── python/                    # pytest suite (prefilter, schema, secret cache, idempotency, DLQ, FinOps)
├── scripts/
│   ├── verify_pipeline_mock.py    # Offline 4-drill end-to-end verifier ($0.00 cloud cost)
│   └── seed_secret.sh             # Out-of-band gcloud secrets versions add helper
├── docs/
│   ├── INTERVIEW_NOTES.md         # Trade-offs, IAM/Secret Manager security, failure handling
│   └── evidence/                  # Captured test, curl, verifier, and Terraform validation/plan logs
└── .github/workflows/ci.yml       # Automated CI (.NET 10 + Python 3.12 + Terraform validate)
```

---

## Local Setup & Offline Verification ($0.00 Cost)

### 1. Run Service A (.NET 10 Minimal API) & xUnit Tests

```bash
dotnet test tests/IngestionApi.Tests/IngestionApi.Tests.csproj --verbosity normal
```

Start the API locally in mock mode:

```bash
cd src/dotnet-ingestion-api
SIGNER_MODE=mock JOB_STORE_MODE=mock dotnet run --urls http://127.0.0.1:5080
```

Test endpoints with `curl`:

```bash
curl -s http://127.0.0.1:5080/health | jq .

curl -s -X POST http://127.0.0.1:5080/api/v1/uploads/sign \
  -H "Content-Type: application/json" \
  -H "traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" \
  -d '{"asset_id":"PUMP-042","filename":"thermal.png","content_type":"image/png","size_bytes":4096}' | jq .
```

### 2. Run Service B (Python 3.12 Async Worker) `pytest` Suite

```bash
source ~/venv/bin/activate
pytest tests/python/ -v
```

### 3. Run Offline 4-Drill Verifier

```bash
source ~/venv/bin/activate
python scripts/verify_pipeline_mock.py
```

---

## GCP Deployment & Cost Cleanup (Terraform)

All IaC defaults are cost-safe (`deploy_cloud_run = false`, `manage_firestore_database = false`, `object_ttl_days = 7`, `max_instance_count = 2`).

```bash
cd infra/terraform
terraform init
terraform validate
terraform plan
```

To provision infrastructure and seed the Gemini API key **out-of-band** (never in `tfstate`):

```bash
terraform apply
GEMINI_API_KEY="<your-key>" ../../scripts/seed_secret.sh
```

### Cost Cleanup (`terraform destroy`)

Always tear down billable infrastructure after live testing:

```bash
cd infra/terraform
terraform destroy -auto-approve
```

---

## Verification Evidence

All captured real test logs are stored in [`docs/evidence/`](docs/evidence/):
- [`docs/evidence/dotnet_test.log`](docs/evidence/dotnet_test.log) — .NET 10 xUnit suite
- [`docs/evidence/pytest.log`](docs/evidence/pytest.log) — Python 3.12 pytest suite
- [`docs/evidence/verify_pipeline_mock.log`](docs/evidence/verify_pipeline_mock.log) — Offline 4-drill verifier output
- [`docs/evidence/api_curl_checks.log`](docs/evidence/api_curl_checks.log) — Live local `curl` checks against Service A
- [`docs/evidence/terraform_validate_plan.log`](docs/evidence/terraform_validate_plan.log) — `terraform fmt`, `validate`, and `plan` output
- [`docs/evidence/teardown.log`](docs/evidence/teardown.log) — Verification that zero billable GCP resources are running
