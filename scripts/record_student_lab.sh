#!/usr/bin/env bash
set -euo pipefail

# Recorded Student GCP Lab Rebuild & Teardown Walkthrough
# Writes full timestamped output with [STEP X/Y] headers and echoed commands to:
#   docs/evidence/student_lab_walkthrough.log
# NEVER prints secret values.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
TF_DIR="${REPO_ROOT}/infra/terraform"
LOG_FILE="${REPO_ROOT}/docs/evidence/student_lab_walkthrough.log"

PROJECT_ID="${GCP_PROJECT_ID:-project-05778878-b8ca-4804-b1f}"
REGION="${GCP_REGION:-us-central1}"
SECRET_ID="${GEMINI_SECRET_NAME:-gemini-api-key}"
BUCKET_NAME="${PROJECT_ID}-scada-artifacts"
TOTAL_STEPS=10

mkdir -p "${REPO_ROOT}/docs/evidence"

step_header() {
  local num="$1"
  local title="$2"
  echo ""
  echo "================================================================================"
  echo "[STEP ${num}/${TOTAL_STEPS}] ${title}"
  echo "Timestamp (UTC): $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "================================================================================"
}

run_cmd() {
  echo "+ $*"
  "$@"
}

seed_secret_silently_if_needed() {
  local enabled_v1
  enabled_v1="$(gcloud secrets versions list "${SECRET_ID}" \
    --project="${PROJECT_ID}" \
    --filter="state=ENABLED" \
    --format="value(name.basename())" 2>/dev/null | grep -E '^1$' || true)"

  if [[ "${enabled_v1}" == "1" ]]; then
    echo "Secret ${SECRET_ID} version 1 is already enabled; skipping out-of-band seed."
    return 0
  fi

  # Resolve Gemini API key silently from env or local .env files (NEVER echo/log value)
  local key_val=""
  if [[ -n "${GEMINI_API_KEY:-}" ]]; then
    key_val="${GEMINI_API_KEY}"
  elif [[ -n "${GOOGLE_API_KEY:-}" ]]; then
    key_val="${GOOGLE_API_KEY}"
  else
    local candidate_env
    for candidate_env in \
      "${REPO_ROOT}/.env" \
      "${HOME}/projects/gcp-langgraph-scada-hitl/.env" \
      "${HOME}/projects/gcp-a2a-mcp-scada/.env" \
      "${HOME}/projects/gcp-agent-eval-harness/.env" \
      "${HOME}/projects/gcp-agent-otel-observability/.env"; do
      if [[ -f "${candidate_env}" ]]; then
        key_val="$(python3 - "${candidate_env}" <<'PY'
import sys
from pathlib import Path

env_path = Path(sys.argv[1])
for raw in env_path.read_text(encoding="utf-8").splitlines():
    line = raw.strip()
    if not line or line.startswith("#"):
        continue
    if line.startswith("export "):
        line = line[len("export "):].strip()
    for k in ("GEMINI_API_KEY=", "GOOGLE_API_KEY="):
        if line.startswith(k):
            val = line.split("=", 1)[1].strip().strip('"').strip("'")
            if val:
                sys.stdout.write(val)
                sys.exit(0)
PY
)"
        if [[ -n "${key_val}" ]]; then
          echo "Resolved Gemini API key silently from local env config (value redacted)."
          break
        fi
      fi
    done
  fi

  if [[ -z "${key_val}" ]]; then
    echo "ERROR: Could not locate GEMINI_API_KEY/GOOGLE_API_KEY to seed ${SECRET_ID}." >&2
    return 1
  fi

  echo "+ ./scripts/seed_secret.sh (stdin redacted)"
  printf '%s' "${key_val}" | "${REPO_ROOT}/scripts/seed_secret.sh"
  unset key_val
}

main() {
  cd "${REPO_ROOT}"

  local needs_cleanup=0
  emergency_cleanup() {
    local rc=$?
    if [[ ${rc} -ne 0 && ${needs_cleanup} -eq 1 ]]; then
      echo ""
      echo "[SAFETY TRAP] Walkthrough exited with code ${rc} while GCP resources may exist. Running emergency teardown..."
      (
        cd "${TF_DIR}"
        terraform destroy -auto-approve \
          -var="deploy_cloud_run=false" \
          -var="manage_firestore_database=true" || true
      )
      if gcloud firestore databases list --project="${PROJECT_ID}" --format="value(name)" 2>/dev/null | grep -q '/databases/(default)$'; then
        gcloud firestore databases delete --database="(default)" --project="${PROJECT_ID}" --quiet || true
      fi
    fi
    return ${rc}
  }
  trap emergency_cleanup EXIT

  echo "================================================================================"
  echo "GCP Event-Driven Multimodal AI Pipeline - Recorded Student Lab Rebuild"
  echo "Repository:      ${REPO_ROOT}"
  echo "GCP Project:     ${PROJECT_ID}"
  echo "Region:          ${REGION}"
  echo "Started (UTC):   $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "================================================================================"

  # Activate Python virtual environment per global standards
  if [[ -f "${HOME}/venv/bin/activate" ]]; then
    # shellcheck disable=SC1091
    source "${HOME}/venv/bin/activate"
  fi

  # ----------------------------------------------------------------------------
  # STEP 1: Pre-flight git status & 0 leftover lab processes
  # ----------------------------------------------------------------------------
  step_header 1 "Pre-Flight Check: Git Status & Zero Leftover Pipeline Processes"
  run_cmd git status --short --branch
  echo "+ Checking for leftover pipeline dotnet/python/terraform processes..."
  local leftover
  leftover="$(ps -eo pid=,comm=,args= | awk '
    ($2 == "terraform") ||
    ($2 == "dotnet" && $0 ~ /IngestionApi/) ||
    ($2 ~ /^python/ && $0 ~ /(verify_pipeline_live\.py|verify_pipeline_mock\.py|ai_worker)/)
  ' || true)"
  if [[ -n "${leftover}" ]]; then
    echo "ERROR: Found leftover pipeline processes:"
    echo "${leftover}"
    return 1
  fi
  echo "PASS: 0 leftover pipeline dotnet/python/terraform processes detected."

  # ----------------------------------------------------------------------------
  # STEP 2: Terraform fmt -check, init -input=false, validate & retry policy check
  # ----------------------------------------------------------------------------
  step_header 2 "Terraform Format Check, Init, Validate & Pub/Sub Retry Policy (2s-5s)"
  pushd "${TF_DIR}" >/dev/null
  run_cmd terraform fmt -check -diff
  run_cmd terraform init -input=false
  run_cmd terraform validate
  echo "+ Verifying Pub/Sub retry_policy (2s-5s) in infra/terraform/pubsub.tf"
  run_cmd grep -n -A3 'retry_policy' "${TF_DIR}/pubsub.tf"
  popd >/dev/null

  # ----------------------------------------------------------------------------
  # STEP 3: Terraform Apply
  # ----------------------------------------------------------------------------
  step_header 3 "Terraform Apply (deploy_cloud_run=false, manage_firestore_database=true)"
  needs_cleanup=1
  pushd "${TF_DIR}" >/dev/null
  run_cmd terraform apply -auto-approve \
    -var="deploy_cloud_run=false" \
    -var="manage_firestore_database=true"
  popd >/dev/null
  echo "+ Confirming live Pub/Sub subscription retry policy (2s-5s):"
  run_cmd gcloud pubsub subscriptions describe scada-artifacts-worker-sub \
    --project="${PROJECT_ID}" \
    --format="yaml(name,retryPolicy,deadLetterPolicy)"

  # ----------------------------------------------------------------------------
  # STEP 4: Secret Manager v1 Verification & Terraform State Secret Hygiene
  # ----------------------------------------------------------------------------
  step_header 4 "Verify Secret Manager (gemini-api-key v1 enabled) & Zero Secrets in tfstate"
  seed_secret_silently_if_needed
  run_cmd gcloud secrets versions list "${SECRET_ID}" \
    --project="${PROJECT_ID}" \
    --format="table(name.basename():label=VERSION,state:label=STATE,createTime:label=CREATED)"

  local v1_state
  v1_state="$(gcloud secrets versions describe 1 --secret="${SECRET_ID}" --project="${PROJECT_ID}" --format="value(state)")"
  if [[ "${v1_state^^}" != "ENABLED" ]]; then
    echo "ERROR: Expected ${SECRET_ID} version 1 to be ENABLED, got: ${v1_state}" >&2
    return 1
  fi
  echo "PASS: ${SECRET_ID} version 1 is ENABLED."

  echo "+ Checking infra/terraform/terraform.tfstate for secret_data or secret payload leakage (value redacted)..."
  python3 - "${PROJECT_ID}" "${SECRET_ID}" "${TF_DIR}/terraform.tfstate" <<'PY'
import sys
from pathlib import Path
from google.cloud import secretmanager

project_id, secret_id, tfstate_path = sys.argv[1], sys.argv[2], Path(sys.argv[3])
state_text = tfstate_path.read_text(encoding="utf-8")

client = secretmanager.SecretManagerServiceClient()
secret_val = client.access_secret_version(
    request={"name": f"projects/{project_id}/secrets/{secret_id}/versions/1"}
).payload.data.decode("utf-8").strip()

assert secret_val, "Secret v1 payload is empty"
assert secret_val not in state_text, "SECURITY FAILURE: secret value found in terraform.tfstate!"
assert "secret_data" not in state_text, "SECURITY FAILURE: secret_data attribute found in terraform.tfstate!"
print("PASS: gemini-api-key v1 payload is ABSENT from infra/terraform/terraform.tfstate.")
print("PASS: no secret_data material in infra/terraform/terraform.tfstate.")
PY

  run_cmd gcloud secrets get-iam-policy "${SECRET_ID}" --project="${PROJECT_ID}" --format=json

  # Brief pause for freshly created GCS->Pub/Sub and DLQ IAM propagation
  echo "+ Waiting 10s for GCP IAM & Pub/Sub notification propagation..."
  sleep 10

  # ----------------------------------------------------------------------------
  # STEP 5: Live 4-Drill GCP Pipeline Verification (180s timeout)
  # ----------------------------------------------------------------------------
  step_header 5 "Live 4-Drill GCP Pipeline Verification (180s timeout)"
  run_cmd timeout 180 python3 "${REPO_ROOT}/scripts/verify_pipeline_live.py"

  # ----------------------------------------------------------------------------
  # STEP 6: .NET 10 Ingestion API Unit Tests
  # ----------------------------------------------------------------------------
  step_header 6 ".NET 10 Ingestion API Unit Tests (dotnet test)"
  run_cmd dotnet test "${REPO_ROOT}/tests/IngestionApi.Tests/IngestionApi.Tests.csproj" --verbosity normal

  # ----------------------------------------------------------------------------
  # STEP 7: Python 3.12 AI Worker Unit Tests
  # ----------------------------------------------------------------------------
  step_header 7 "Python 3.12 AI Worker Unit Tests (pytest -v)"
  run_cmd pytest -v

  # ----------------------------------------------------------------------------
  # STEP 8: Terraform Destroy
  # ----------------------------------------------------------------------------
  step_header 8 "Terraform Destroy (deploy_cloud_run=false, manage_firestore_database=true)"
  pushd "${TF_DIR}" >/dev/null
  run_cmd terraform destroy -auto-approve \
    -var="deploy_cloud_run=false" \
    -var="manage_firestore_database=true"
  popd >/dev/null

  # ----------------------------------------------------------------------------
  # STEP 9: Delete Lab (default) Firestore Database if Present
  # ----------------------------------------------------------------------------
  step_header 9 "Delete Lab (default) Firestore Database If Present"
  if gcloud firestore databases list --project="${PROJECT_ID}" --format="value(name)" 2>/dev/null | grep -q '/databases/(default)$'; then
    run_cmd gcloud firestore databases delete --database="(default)" --project="${PROJECT_ID}" --quiet
  else
    echo "Firestore (default) database already absent."
  fi

  # ----------------------------------------------------------------------------
  # STEP 10: Verify Zero Billable Pipeline Resources Remaining
  # ----------------------------------------------------------------------------
  step_header 10 "Verify Zero Billable Pipeline Resources Remaining"
  echo "--- Cloud Run Services ---"
  run_cmd gcloud run services list --project="${PROJECT_ID}" --region="${REGION}"

  echo "--- Pipeline GCS Bucket (expect 404 / not found) ---"
  if gcloud storage buckets describe "gs://${BUCKET_NAME}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
    echo "ERROR: Bucket gs://${BUCKET_NAME} still exists!" >&2
    return 1
  else
    echo "PASS: gs://${BUCKET_NAME} not found (destroyed)."
  fi

  echo "--- Pub/Sub Topics ---"
  run_cmd gcloud pubsub topics list --project="${PROJECT_ID}"
  if [[ -n "$(gcloud pubsub topics list --project="${PROJECT_ID}" --filter="name~scada-" --format="value(name)")" ]]; then
    echo "ERROR: Pipeline Pub/Sub topics still exist!" >&2
    return 1
  fi

  echo "--- Pub/Sub Subscriptions ---"
  run_cmd gcloud pubsub subscriptions list --project="${PROJECT_ID}"
  if [[ -n "$(gcloud pubsub subscriptions list --project="${PROJECT_ID}" --filter="name~scada-" --format="value(name)")" ]]; then
    echo "ERROR: Pipeline Pub/Sub subscriptions still exist!" >&2
    return 1
  fi

  echo "--- Secret Manager Secrets ---"
  run_cmd gcloud secrets list --project="${PROJECT_ID}"
  if [[ -n "$(gcloud secrets list --project="${PROJECT_ID}" --filter="name~${SECRET_ID}" --format="value(name)")" ]]; then
    echo "ERROR: Secret ${SECRET_ID} still exists!" >&2
    return 1
  fi

  echo "--- Firestore Databases ---"
  run_cmd gcloud firestore databases list --project="${PROJECT_ID}"
  if [[ -n "$(gcloud firestore databases list --project="${PROJECT_ID}" --format="value(name)")" ]]; then
    echo "ERROR: Firestore database still exists!" >&2
    return 1
  fi

  echo "--- Pipeline Service Accounts ---"
  run_cmd gcloud iam service-accounts list --project="${PROJECT_ID}" \
    --filter="email:(sa-dotnet-ingestion OR sa-python-ai-worker)"
  if [[ -n "$(gcloud iam service-accounts list --project="${PROJECT_ID}" --filter="email:(sa-dotnet-ingestion OR sa-python-ai-worker)" --format="value(email)")" ]]; then
    echo "ERROR: Pipeline service accounts still exist!" >&2
    return 1
  fi

  echo "--- Cloud SQL Instances ---"
  run_cmd gcloud sql instances list --project="${PROJECT_ID}"

  echo "--- Terraform State Check ---"
  pushd "${TF_DIR}" >/dev/null
  local state_resources
  state_resources="$(terraform state list 2>/dev/null || true)"
  if [[ -n "${state_resources}" ]]; then
    echo "ERROR: Resources still present in Terraform state:" >&2
    echo "${state_resources}" >&2
    popd >/dev/null
    return 1
  fi
  echo "PASS: 0 resources remaining in Terraform state."
  popd >/dev/null

  needs_cleanup=0
  echo ""
  echo "================================================================================"
  echo "STUDENT LAB REBUILD COMPLETE: ALL 10 STEPS PASSED, 0 BILLABLE RESOURCES REMAINING"
  echo "Finished (UTC):  $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "Log saved to:    ${LOG_FILE}"
  echo "================================================================================"
}

main 2>&1 | tee "${LOG_FILE}"
