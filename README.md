<img width="1344" height="756" alt="gcp project 9" src="https://github.com/user-attachments/assets/02acb307-1148-4e08-a89f-1eaefbebce8e" />

# GCP Event-Driven Multimodal AI Document & Telemetry Pipeline

An event-driven industrial SCADA artifact triage pipeline on Google Cloud implementing the **"Deterministic Sandwich"** architecture:

- **Service A (`.NET 10` Minimal API)** issues keyless 5-minute GCS V4 Signed PUT URLs via IAM `signBlob` (`incoming/{asset_id}/{filename}`), enforces MIME & size guardrails at the edge, stamps `x-goog-meta-traceparent` for async W3C trace linking, and has **ZERO Secret Manager access**.
- **Service B (`Python 3.12` Async Worker)** pulls `OBJECT_FINALIZE` notifications from Pub/Sub, caches `gemini-api-key` once at startup from Secret Manager, deduplicates via an atomic Firestore lock keyed on `(bucket, object_name, generation)`, bypasses Gemini completely for structured JSON telemetry (**$0.00, <5ms**), routes visual/PDF artifacts to **Gemini 3.5 Flash Lite (`gemini-3.5-flash-lite`)** with strict Pydantic JSON Schema validation (`ot_write_policy="read_only"`), meters FinOps token cost, publishes ordered summaries (`ordering_key=asset_id`), and quarantines poison pills via Dead-Letter Topic (`scada-artifacts-dlq`, `max_delivery_attempts=5`).

---

## Plain-English Mental Model: The "December 2026 Holiday Storm Airport Fast-Track"

Imagine a packed airport during a **December 2026 holiday storm**. Thousands of travelers (SCADA sensor telemetry, thermal photos, and maintenance PDFs) arrive at once. Running every single person through a slow manual X-ray would melt down the terminal and blow the budget. Instead, the airport runs a **Fast-Track Deterministic Sandwich**:

| Airport Fast-Track Role | GCP / Pipeline Component | What It Does |
|---|---|---|
| **Check-In Desk + 5-Minute Bag-Drop Pass** | **`.NET 10` Minimal API** (`sa-dotnet-ingestion`) | Verifies your ticket (MIME type & file size) and hands you a 5-minute **V4 Signed PUT URL** stamped with a **W3C `traceparent` barcode** so you drop your bag straight into the bay without clogging the desk—and without the clerk ever knowing any scanner PINs. |
| **Luggage Bays (`incoming/`, `processed/`, `quarantine/`) + 7-Day Auto-Cleanup** | **Cloud Storage (GCS)** | Holds raw drops in `incoming/`, cleared triage forms in `processed/`, and damaged bags in `quarantine/`. A 7-day lifecycle rule automatically sweeps old luggage so storage never piles up. |
| **Baggage Conveyor Belt + Damaged-Bag Side Chute** | **Cloud Pub/Sub + Exponential Backoff + Dead-Letter Topic (`scada-artifacts-dlq`)** | Moves each newly dropped bag from `incoming/` to the inspection team. If a scanner briefly hiccups (HTTP 429/503), the belt backs off and retries; if a bag is permanently jammed after 5 tries, it drops down the side chute (`scada-artifacts-dlq`) to `quarantine/`. |
| **Master Inspection Clipboard** | **Cloud Firestore** | Atomic idempotency lock keyed on **`(bucket, object, generation)`**. Before scanning any bag, inspectors check the clipboard—if that exact bag generation was already cleared, it is skipped immediately for `$0.00` (preventing duplicate scans). |
| **Automated e-Gate / NEXUS Lane** | **Classic Deterministic Pre-Filter** | Clean digital **JSON telemetry** passports tap through the e-Gate in **`<5ms` for `$0.00`** using pure threshold rules—never touching the AI scanner. |
| **Biometric Scanner PIN Safe** | **Secret Manager (`gemini-api-key`)** | Locked safe holding `gemini-api-key`, accessible **ONLY** to the Python worker service account (`sa-python-ai-worker`), read **once at startup** and cached in memory. |
| **Multimodal Customs X-Ray** | **Python 3.12 Worker + Gemini (`gemini-3.5-flash-lite`)** | Only messy inspection photos (PNG/JPEG) and maintenance PDFs go through the X-Ray, which converts unstructured visuals into a strict **Pydantic JSON customs form** (`ot_write_policy="read_only"`). |

---

## Architecture ("Deterministic Sandwich" Pattern)

```mermaid
flowchart LR
    Client["SCADA Edge / Inspector"] -->|"1. POST /api/v1/uploads/sign"| API["Service A: .NET 10 Minimal API<br/>(Check-In Desk • ZERO Secret Access)"]
    API -->|"2. IAM signBlob 5m V4 URL<br/>+ x-goog-meta-traceparent"| Client
    API -.->|"GET /api/v1/jobs/{job_id}"| FS[("Cloud Firestore<br/>Master Inspection Clipboard<br/>Idempotency Lock & Job Status")]

    Client -->|"3. Direct PUT bytes"| GCS_IN[("Cloud Storage<br/>incoming/{asset_id}/{file}<br/>7-day lifecycle TTL")]
    GCS_IN -->|"4. OBJECT_FINALIZE"| ING_TOPIC[["Pub/Sub Topic<br/>scada-artifacts-ingest"]]
    ING_TOPIC --> WORKER_SUB[["Pull Sub<br/>scada-artifacts-worker-sub<br/>(backoff + DLQ max=5)"]]
    WORKER_SUB --> WORKER["Service B: Python 3.12 Async Worker<br/>(sa-python-ai-worker)"]

    SM[("Secret Manager<br/>gemini-api-key<br/>(PIN Safe • cached at startup)")] -->|"per-secret accessor"| WORKER
    WORKER <-->|"Atomic lock:<br/>bucket+object+generation"| FS

    subgraph Sandwich["Deterministic Sandwich Router"]
        direction TB
        ROUTE{"MIME Type?"}
        DET["Automated e-Gate / NEXUS Lane<br/>Classic Deterministic Pre-Filter<br/>0 tokens • $0.00 • &lt;5ms"]
        AI["Multimodal Customs X-Ray<br/>Gemini 3.5 Flash Lite (gemini-3.5-flash-lite)<br/>Strict Pydantic TriageReport Schema<br/>ot_write_policy=read_only + OTel Link"]
        ROUTE -->|"application/json"| DET
        ROUTE -->|"image/png, image/jpeg, application/pdf"| AI
    end

    WORKER --> ROUTE
    DET --> GCS_OUT[("Cloud Storage<br/>processed/{asset_id}/*.triage.json")]
    AI --> GCS_OUT
    DET --> OUT_TOPIC[["Pub/Sub Topic<br/>scada-triage-completed<br/>(ordering_key=asset_id)"]]
    AI --> OUT_TOPIC

    WORKER_SUB -.->|"Poison pill after 5 attempts"| DLQ_TOPIC[["Dead-Letter Topic<br/>scada-artifacts-dlq"]]
    DLQ_TOPIC --> DLQ_HANDLER["DLQ Quarantine Handler"]
    DLQ_HANDLER -->|"Copy bad artifact"| GCS_Q[("Cloud Storage<br/>quarantine/{asset_id}/{file}")]
    DLQ_HANDLER -->|"status=QUARANTINED"| FS
```

---

## Azure-to-GCP Architecture Mapping

For engineers coming from Azure enterprise architectures, every component in this pipeline maps cleanly 1-to-1 to managed GCP equivalents:

| Azure Service | GCP Equivalent Used Here | Role in This Pipeline |
|---|---|---|
| **Azure Blob Storage** (+ SAS URLs & Lifecycle Mgmt) | **Cloud Storage (GCS)** (+ V4 Signed PUT URLs & 7-day TTL) | Direct-to-bucket uploads (`incoming/`), structured outputs (`processed/`), poison-pill isolation (`quarantine/`), and automatic 7-day expiry. |
| **Azure Service Bus + DLQ** | **Cloud Pub/Sub + Dead-Letter Topic (`scada-artifacts-dlq`)** | Decoupled event delivery from GCS `OBJECT_FINALIZE`, exponential backoff retries, ordered downstream delivery (`ordering_key=asset_id`), and 5-attempt DLQ routing. |
| **Azure Key Vault Secrets** | **Secret Manager** (`gemini-api-key`) | Stores the Gemini API key out-of-band (never in Terraform state), granted exclusively to `sa-python-ai-worker` via per-secret IAM and cached once at startup. |
| **Azure Table Storage / Cosmos DB** | **Cloud Firestore** (Native Mode) | Low-latency atomic idempotency lock keyed on `(bucket, object, generation)` and job status tracking for `GET /api/v1/jobs/{job_id}`. |
| **Azure Container Apps / App Service** | **Cloud Run** (`max_instance_count = 2`) | Scale-to-zero serverless hosting for Service A (`.NET 10`) and Service B (`Python 3.12`) with strict concurrency/cost caps. |
| **Azure Managed Identity** | **GCP Service Accounts + IAM `signBlob`** | Keyless workload identity—Service A signs GCS V4 URLs via IAM `signBlob` with zero static JSON keys on disk. |

---

## `$0.00` Always Free Cost Table

Designed for portfolio verification and low-volume SCADA triage within Google Cloud's Always Free tier (and completely `$0.00` offline via `verify_pipeline_mock.py`):

| GCP Service | Always Free / Free-Tier Quota | Pipeline Guardrail / Usage | Est. Monthly Cost |
|---|---|---|---|
| **Cloud Run** (Service A & B) | 2M requests, 360k vCPU-sec, 180k GiB-sec / month | `min_instance_count = 0`, `max_instance_count = 2`, scale-to-zero | **`$0.00`** |
| **Cloud Storage (GCS)** | 5 GB-months Standard (`us-central1`), 5k Class A / 50k Class B ops | 7-day lifecycle auto-delete rule (`object_ttl_days = 7`) | **`$0.00`** |
| **Cloud Pub/Sub** | 10 GB message volume / month | Tiny JSON event metadata + DLQ routing (`scada-artifacts-dlq`) | **`$0.00`** |
| **Cloud Firestore** | 1 GiB storage, 50k reads, 20k writes, 20k deletes / day | Compact idempotency lock docs keyed on `(bucket, object, generation)` | **`$0.00`** |
| **Secret Manager** | 6 active secret versions, 10k access operations / month | 1 secret (`gemini-api-key`), fetched **once** at worker startup (cached in memory) | **`$0.00`** |
| **Gemini (`gemini-3.5-flash-lite`)** | Free tier / offline mock mode + Deterministic Pre-Filter | Clean JSON telemetry bypasses AI (`0` tokens, `$0.00`); duplicate deliveries skipped via Firestore lock (`$0.00`) | **`$0.00`** |
| **Total (Portfolio / Offline Drill Mode)** | — | **All billable IaC torn down after live verification** | **`$0.00 / mo`** |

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
│   ├── verify_pipeline_live.py    # Live 4-drill end-to-end verifier against real GCP & Gemini 3.5 Flash Lite
│   ├── verify_pipeline_mock.py    # Offline 4-drill end-to-end verifier ($0.00 cloud cost)
│   └── seed_secret.sh             # Out-of-band gcloud secrets versions add helper
├── docs/
│   ├── INTERVIEW_NOTES.md         # Trade-offs, IAM/Secret Manager security, failure handling
│   └── evidence/                  # Captured test, curl, verifier, and Terraform validation/plan logs
└── .github/workflows/ci.yml       # Automated CI (.NET 10 + Python 3.12 + 4-drill verifier + Terraform validate)
```

---

## Local Setup & Offline Verification (`$0.00` Cost)

### 1. Run Service A (`.NET 10` Minimal API) & xUnit Tests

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

### 2. Run Service B (`Python 3.12` Async Worker) `pytest` Suite

```bash
source ~/venv/bin/activate
pytest tests/python/ -v
```

### 3. Run Offline 4-Drill Verifier

Exercises all 4 architectural drills offline (`$0.00`):
1. **Deterministic JSON Pre-Filter bypass** (`0` tokens, `$0.00`, `<5ms`)
2. **Multimodal photo/PDF extraction** (`gemini-3.5-flash-lite` + strict Pydantic + OTel Span Link)
3. **Duplicate delivery skip** (Firestore `(bucket, object, generation)` lock -> `0` extra Gemini calls)
4. **Transient 429 backoff + Corrupt PDF poison-pill -> DLQ (`scada-artifacts-dlq`) -> `quarantine/`**

```bash
source ~/venv/bin/activate
python scripts/verify_pipeline_mock.py
```

---

## GCP Deployment & Cost Cleanup (Terraform)

All IaC defaults are cost-safe (`deploy_cloud_run = false`, `manage_firestore_database = false`, `object_ttl_days = 7`, `max_instance_count = 2`).

```bash
cd infra/terraform
terraform init -backend=false
terraform validate
```

To plan/apply against GCP (`project-05778878-b8ca-4804-b1f`) and seed the Gemini API key **out-of-band** (never in `tfstate`):

```bash
cd infra/terraform
terraform init
terraform plan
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

## Verified Live GCP 4-Drill Results (`2026-12-25T04:23:23Z`)

Executed live via `python scripts/verify_pipeline_live.py` against `project-05778878-b8ca-4804-b1f` (GCS `OBJECT_FINALIZE` notifications, Cloud Pub/Sub StreamingPull + Dead-Letter Topic, Secret Manager startup cache, Cloud Firestore `triage_jobs` + `scada_idempotency`, and **`gemini-3.5-flash-lite`**):

| Drill | Artifact / Path | Processing Path | Severity / LOTO | Gemini Calls | Tokens | Cost (USD) | Latency | Verified Outcome |
|---|---|---|---|---:|---:|---:|---:|---|
| **1 (e-Gate)** | `incoming/PUMP-042/scada-telemetry.json` | `deterministic_prefilter` | `CRITICAL` / `True` | `0` | `0` | `$0.000000` | `0.149 ms` | `processed/PUMP-042/scada-telemetry.triage.json` + ordered event (`ordering_key=PUMP-042`) |
| **2a (Multimodal X-Ray PNG)** | `incoming/PUMP-088/thermal-hotspot.png` | `multimodal_ai` (`gemini-3.5-flash-lite`) | `CRITICAL` / `True` | `1` | `1,293` | `$0.000124` | `1,583.9 ms` | `processed/PUMP-088/thermal-hotspot.triage.json` + ordered event (`ordering_key=PUMP-088`) |
| **2b (Multimodal X-Ray PDF)** | `incoming/COMP-101/inspection-report.pdf` | `multimodal_ai` (`gemini-3.5-flash-lite`) | `NORMAL` / `False` | `1` | `869` | `$0.000126` | `5,745.7 ms` | `processed/COMP-101/inspection-report.triage.json` + ordered event (`ordering_key=COMP-101`) + OTel Span Link |
| **3 (Clipboard Idempotency)** | Duplicate `OBJECT_FINALIZE` (`PUMP-088`, same generation) | `DUPLICATE_SKIPPED` | — | `0` | `0` | `$0.000000` | — | Atomic Firestore `(bucket, object, generation)` lock skipped duplicate |
| **4 (Side Chute DLQ)** | `incoming/PUMP-404/corrupt-report.pdf` | `NACKED_POISON_PILL` (5 attempts) -> `QUARANTINED` | — | `0` | `0` | `$0.000000` | — | Forwarded to `scada-artifacts-dlq` (`delivery_count=5`) -> `quarantine/PUMP-404/corrupt-report.pdf` + Firestore `QUARANTINED` |
| **Total** | **All 4 Live GCP Drills Passed (`0` failures)** | Secret Manager fetches: **`1`** (cached at startup) | `ot_write_policy="read_only"` | **`2`** | **`2,162`** | **`$0.000250`** | — | **19/19 `.NET 10` xUnit + 9/9 `pytest` passing** |

---

## Live Side-by-Side Proof: Deterministic e-Gate vs. Multimodal AI

From the `2026-12-25T04:23:23Z` live GCP run (`project-05778878-b8ca-4804-b1f`), routing structured telemetry through the Deterministic Pre-Filter instead of an LLM delivered a **~10,630x latency speedup** at **$0.00 AI cost**, while reserving multimodal inference strictly for unstructured visual/PDF inspection artifacts:

| Metric | `PUMP-042` (Deterministic e-Gate) | `PUMP-088` (Multimodal AI X-Ray) |
| :--- | :--- | :--- |
| **Processing Path / Engine** | `deterministic_prefilter` | `gemini-3.5-flash-lite` |
| **Latency** | **0.149 ms** (`~10,630x` faster) | 1,583.9 ms |
| **Tokens Consumed** | **0** | 1,293 |
| **AI Cost (USD)** | **$0.00** | $0.000124 |
| **Confidence** | `1.0` | `0.95` |
| **Extraction Behavior** | Exact sensor threshold evaluation | `metric_value=null` (refused to hallucinate unprinted numbers) |

* **End-to-End Efficiency:** **4/4 live drills passed for `$0.000250` total** across structured JSON, thermal PNG, maintenance PDF, duplicate delivery, and corrupt-PDF DLQ quarantine (independently reproduced in a follow-up manual run at `04:41:29Z` for `$0.000252`).
* **Zero Wasted Calls:** **0 wasted Gemini calls** on duplicate Pub/Sub delivery (blocked by the atomic Firestore `(bucket, object, generation)` lock) and **0 wasted Gemini calls** on the corrupt PDF poison pill (nacked 5x → `scada-artifacts-dlq` → `quarantine/`).

---

## Live GCP Engineering Lessons Learned

1. **Pub/Sub Ordered Subscription StreamingPull Stall (`seek(time=now)` vs. Unary `pull()`):** Performing a startup unary `pull()` on an ordered Pub/Sub subscription (`enable_message_ordering=true`) leaves leased messages in-flight and can stall subsequent StreamingPull delivery for the same `ordering_key`. Replacing startup unary `pull()` drain logic with `seek(time=now)` cleanly fast-forwards the subscription cursor without stalling ordered StreamingPull delivery.
2. **Transient HTTP 503 Recovery & Stale Firestore `error_message`:** When a Gemini call fails transiently with HTTP `503` (recording an `error_message` on the Firestore job document) and subsequently succeeds on Pub/Sub retry, the recovery write must explicitly clear the stale `error_message` field (`None` / delete) so `COMPLETED` triage records never carry misleading prior failure text.

---

## Teardown Verification

All live lab GCP resources in `project-05778878-b8ca-4804-b1f` were torn down on `2026-12-25` via `terraform destroy -auto-approve -var="deploy_cloud_run=false" -var="manage_firestore_database=true"` (**33 Terraform resources destroyed**: GCS bucket + notification, 3 Pub/Sub topics, 3 Pub/Sub subscriptions, Secret Manager secret, 2 service accounts, IAM bindings, and project API registrations), plus removal of the lab `(default)` Firestore database (`gcloud firestore databases delete`, as Terraform's `google_firestore_database` defaults to `deletion_policy = "ABANDON"`).

Post-teardown `gcloud` verification confirms **`0` remaining billable pipeline resources** across Cloud Run, GCS (`gs://project-05778878-b8ca-4804-b1f-scada-artifacts` returns `404`), Pub/Sub, Secret Manager, Firestore, pipeline service accounts, and Cloud SQL (**`$0.00` idle spend**). Full command outputs are captured in [`docs/evidence/teardown.log`](docs/evidence/teardown.log).

---

## Verification Evidence

All captured sanitized test and live GCP verification logs (zero secrets) are stored in [`docs/evidence/`](docs/evidence/):
- [`docs/evidence/verify_pipeline_live.log`](docs/evidence/verify_pipeline_live.log) — Live 4-drill GCP + `gemini-3.5-flash-lite` verifier output
- [`docs/evidence/live_gcp_verification.log`](docs/evidence/live_gcp_verification.log) — Live GCS bucket, Pub/Sub DLQ, Secret Manager hygiene, and Firestore `triage_jobs` state snapshot
- [`docs/evidence/terraform_apply.log`](docs/evidence/terraform_apply.log) — Live Terraform apply output (`project-05778878-b8ca-4804-b1f`)
- [`docs/evidence/secret_seeding_verification.log`](docs/evidence/secret_seeding_verification.log) — Out-of-band Secret Manager version + per-secret IAM + zero-secret `tfstate` check
- [`docs/evidence/dotnet_test.log`](docs/evidence/dotnet_test.log) — `.NET 10` xUnit suite (`19/19` passed)
- [`docs/evidence/pytest.log`](docs/evidence/pytest.log) — `Python 3.12` pytest suite (`9/9` passed)
- [`docs/evidence/verify_pipeline_mock.log`](docs/evidence/verify_pipeline_mock.log) — Offline 4-drill verifier output
- [`docs/evidence/api_curl_checks.log`](docs/evidence/api_curl_checks.log) — Live local `curl` checks against Service A
- [`docs/evidence/terraform_validate_plan.log`](docs/evidence/terraform_validate_plan.log) — `terraform fmt`, `validate`, and `plan` output
- [`docs/evidence/teardown.log`](docs/evidence/teardown.log) — Live `terraform destroy` (`33` resources) and post-teardown `gcloud` zero-resource verification (`$0.00` idle spend)
