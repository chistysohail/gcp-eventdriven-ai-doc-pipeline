#!/usr/bin/env bash
set -euo pipefail

# Out-of-band Secret Manager version seeder for `gemini-api-key`.
# Keeps secret material completely out of Terraform state and git history.
#
# Usage:
#   GEMINI_API_KEY="AIza..." ./scripts/seed_secret.sh
#   # OR pipe from stdin:
#   printf '%s' "$GEMINI_API_KEY" | ./scripts/seed_secret.sh

PROJECT_ID="${GCP_PROJECT_ID:-project-05778878-b8ca-4804-b1f}"
SECRET_ID="${GEMINI_SECRET_NAME:-gemini-api-key}"

if [[ -n "${GEMINI_API_KEY:-}" ]]; then
  printf '%s' "${GEMINI_API_KEY}" | gcloud secrets versions add "${SECRET_ID}" \
    --project="${PROJECT_ID}" \
    --data-file=- >/dev/null
  echo "Successfully added new secret version to projects/${PROJECT_ID}/secrets/${SECRET_ID} (from GEMINI_API_KEY env)."
elif [[ ! -t 0 ]]; then
  gcloud secrets versions add "${SECRET_ID}" \
    --project="${PROJECT_ID}" \
    --data-file=- >/dev/null
  echo "Successfully added new secret version to projects/${PROJECT_ID}/secrets/${SECRET_ID} (from stdin)."
else
  read -r -s -p "Enter Gemini API key (input hidden): " KEY_INPUT
  echo ""
  if [[ -z "${KEY_INPUT}" ]]; then
    echo "Error: empty key provided. Aborting." >&2
    exit 1
  fi
  printf '%s' "${KEY_INPUT}" | gcloud secrets versions add "${SECRET_ID}" \
    --project="${PROJECT_ID}" \
    --data-file=- >/dev/null
  unset KEY_INPUT
  echo "Successfully added new secret version to projects/${PROJECT_ID}/secrets/${SECRET_ID}."
fi
