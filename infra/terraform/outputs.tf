output "artifacts_bucket_name" {
  description = "GCS bucket for incoming/, processed/, and quarantine/ SCADA artifacts"
  value       = google_storage_bucket.scada_artifacts.name
}

output "ingest_topic_id" {
  description = "Pub/Sub topic receiving GCS OBJECT_FINALIZE notifications for incoming/"
  value       = google_pubsub_topic.artifacts_ingest.id
}

output "worker_subscription_id" {
  description = "Pub/Sub subscription consumed by Service B (Python 3.12 async worker)"
  value       = google_pubsub_subscription.worker_sub.id
}

output "dlq_topic_id" {
  description = "Dead-Letter Topic for poison-pill artifacts after 5 failed delivery attempts"
  value       = google_pubsub_topic.artifacts_dlq.id
}

output "dlq_subscription_id" {
  description = "Dead-Letter Subscription consumed by DLQ quarantine handler"
  value       = google_pubsub_subscription.dlq_sub.id
}

output "triage_completed_topic_id" {
  description = "Ordered Pub/Sub topic for completed triage summaries (ordering_key = asset_id)"
  value       = google_pubsub_topic.triage_completed.id
}

output "dotnet_ingestion_sa_email" {
  description = "Service A (.NET 10) service account email (ZERO Secret Manager access)"
  value       = google_service_account.dotnet_ingestion.email
}

output "python_worker_sa_email" {
  description = "Service B (Python 3.12) service account email (per-secret accessor on gemini-api-key only)"
  value       = google_service_account.python_ai_worker.email
}

output "gemini_secret_container_id" {
  description = "Secret Manager container resource ID (value seeded out-of-band via scripts/seed_secret.sh)"
  value       = google_secret_manager_secret.gemini_api_key.id
}

output "dotnet_ingestion_api_url" {
  description = "Cloud Run URL for Service A (null when deploy_cloud_run = false)"
  value       = var.deploy_cloud_run ? google_cloud_run_v2_service.dotnet_ingestion_api[0].uri : null
}
