# Guarded by var.deploy_cloud_run (default false). Enforces max_instance_count <= 2 cost guardrail.
resource "google_cloud_run_v2_service" "dotnet_ingestion_api" {
  count    = var.deploy_cloud_run ? 1 : 0
  name     = "scada-dotnet-ingestion-api"
  project  = var.project_id
  location = var.region

  template {
    service_account = google_service_account.dotnet_ingestion.email

    scaling {
      min_instance_count = 0
      max_instance_count = var.max_instance_count
    }

    containers {
      image = var.dotnet_api_image

      env {
        name  = "GCP_PROJECT_ID"
        value = var.project_id
      }
      env {
        name  = "ARTIFACTS_BUCKET"
        value = google_storage_bucket.scada_artifacts.name
      }
      env {
        name  = "SIGNER_MODE"
        value = "gcp"
      }
      env {
        name  = "JOB_STORE_MODE"
        value = "firestore"
      }
      env {
        name  = "SIGNER_SERVICE_ACCOUNT"
        value = google_service_account.dotnet_ingestion.email
      }
    }
  }

  depends_on = [google_project_service.enabled]
}
