# -----------------------------------------------------------------------------
# Service Accounts (Least Privilege Separation)
# -----------------------------------------------------------------------------

# Service A (.NET 10 Ingestion API): ZERO Secret Manager permissions.
resource "google_service_account" "dotnet_ingestion" {
  account_id   = "sa-dotnet-ingestion"
  display_name = "SCADA .NET 10 Ingestion API (V4 URL Signer)"
  description  = "Generates 5-minute GCS V4 signed PUT URLs via IAM signBlob and reads job metadata. Has ZERO Secret Manager access."
  project      = var.project_id
}

# Service B (Python 3.12 Async Worker): Per-secret accessor on gemini-api-key ONLY.
resource "google_service_account" "python_ai_worker" {
  account_id   = "sa-python-ai-worker"
  display_name = "SCADA Python 3.12 Multimodal AI Worker"
  description  = "Processes incoming SCADA artifacts via Deterministic Sandwich + Gemini multimodal triage and DLQ quarantine."
  project      = var.project_id
}

# -----------------------------------------------------------------------------
# Service A IAM Bindings (NO Secret Manager bindings!)
# -----------------------------------------------------------------------------

# Allow sa-dotnet-ingestion to call IAM signBlob on ITSELF to sign GCS V4 PUT URLs without static JSON keys.
resource "google_service_account_iam_member" "dotnet_self_token_creator" {
  service_account_id = google_service_account.dotnet_ingestion.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "serviceAccount:${google_service_account.dotnet_ingestion.email}"
}

resource "google_storage_bucket_iam_member" "dotnet_bucket_object_creator" {
  bucket = google_storage_bucket.scada_artifacts.name
  role   = "roles/storage.objectCreator"
  member = "serviceAccount:${google_service_account.dotnet_ingestion.email}"
}

resource "google_project_iam_member" "dotnet_firestore_user" {
  project = var.project_id
  role    = "roles/datastore.user"
  member  = "serviceAccount:${google_service_account.dotnet_ingestion.email}"
}

resource "google_project_iam_member" "dotnet_trace_agent" {
  project = var.project_id
  role    = "roles/cloudtrace.agent"
  member  = "serviceAccount:${google_service_account.dotnet_ingestion.email}"
}

# -----------------------------------------------------------------------------
# Service B IAM Bindings (Per-Secret Accessor on gemini-api-key ONLY)
# -----------------------------------------------------------------------------

resource "google_secret_manager_secret_iam_member" "worker_gemini_secret_accessor" {
  project   = var.project_id
  secret_id = google_secret_manager_secret.gemini_api_key.secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.python_ai_worker.email}"
}

resource "google_storage_bucket_iam_member" "worker_bucket_object_admin" {
  bucket = google_storage_bucket.scada_artifacts.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.python_ai_worker.email}"
}

resource "google_pubsub_subscription_iam_member" "worker_ingest_subscriber" {
  project      = var.project_id
  subscription = google_pubsub_subscription.worker_sub.name
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:${google_service_account.python_ai_worker.email}"
}

resource "google_pubsub_subscription_iam_member" "worker_dlq_subscriber" {
  project      = var.project_id
  subscription = google_pubsub_subscription.dlq_sub.name
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:${google_service_account.python_ai_worker.email}"
}

resource "google_pubsub_topic_iam_member" "worker_triage_publisher" {
  project = var.project_id
  topic   = google_pubsub_topic.triage_completed.name
  role    = "roles/pubsub.publisher"
  member  = "serviceAccount:${google_service_account.python_ai_worker.email}"
}

resource "google_project_iam_member" "worker_firestore_user" {
  project = var.project_id
  role    = "roles/datastore.user"
  member  = "serviceAccount:${google_service_account.python_ai_worker.email}"
}

resource "google_project_iam_member" "worker_trace_agent" {
  project = var.project_id
  role    = "roles/cloudtrace.agent"
  member  = "serviceAccount:${google_service_account.python_ai_worker.email}"
}

# -----------------------------------------------------------------------------
# Google-Managed Service Agent Bindings (GCS Notification + Pub/Sub DLQ)
# -----------------------------------------------------------------------------

# 1) GCS Service Agent needs pubsub.publisher on ingest topic to emit incoming/ OBJECT_FINALIZE events
resource "google_pubsub_topic_iam_member" "gcs_service_agent_publisher" {
  project = var.project_id
  topic   = google_pubsub_topic.artifacts_ingest.name
  role    = "roles/pubsub.publisher"
  member  = "serviceAccount:${data.google_storage_project_service_account.gcs_account.email_address}"
}

# 2) Pub/Sub Service Agent needs BOTH bindings below for GCP Dead-Letter Queue forwarding:
#    (a) roles/pubsub.publisher on Dead-Letter Topic (scada-artifacts-dlq)
#    (b) roles/pubsub.subscriber on Source Subscription (scada-artifacts-worker-sub)
locals {
  pubsub_service_agent = "service-${data.google_project.current.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
}

resource "google_pubsub_topic_iam_member" "pubsub_sa_dlq_publisher" {
  project = var.project_id
  topic   = google_pubsub_topic.artifacts_dlq.name
  role    = "roles/pubsub.publisher"
  member  = "serviceAccount:${local.pubsub_service_agent}"
}

resource "google_pubsub_subscription_iam_member" "pubsub_sa_source_subscriber" {
  project      = var.project_id
  subscription = google_pubsub_subscription.worker_sub.name
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:${local.pubsub_service_agent}"
}
