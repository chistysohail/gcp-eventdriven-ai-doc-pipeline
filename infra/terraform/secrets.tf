# Creates ONLY the Secret Manager container.
# NEVER store secret values in Terraform variables or tfstate; seed out-of-band via scripts/seed_secret.sh.
resource "google_secret_manager_secret" "gemini_api_key" {
  project   = var.project_id
  secret_id = "gemini-api-key"

  replication {
    auto {}
  }

  labels = {
    pipeline = "scada-eventdriven-ai"
    managed  = "terraform-container-only"
  }

  depends_on = [google_project_service.enabled]
}
