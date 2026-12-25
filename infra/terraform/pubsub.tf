resource "google_pubsub_topic" "artifacts_ingest" {
  name       = "scada-artifacts-ingest"
  project    = var.project_id
  depends_on = [google_project_service.enabled]
}

resource "google_pubsub_topic" "artifacts_dlq" {
  name       = "scada-artifacts-dlq"
  project    = var.project_id
  depends_on = [google_project_service.enabled]
}

resource "google_pubsub_topic" "triage_completed" {
  name       = "scada-triage-completed"
  project    = var.project_id
  depends_on = [google_project_service.enabled]
}

# Worker pull subscription with exponential backoff + DLQ forwarding after 5 attempts
resource "google_pubsub_subscription" "worker_sub" {
  name    = "scada-artifacts-worker-sub"
  project = var.project_id
  topic   = google_pubsub_topic.artifacts_ingest.id

  ack_deadline_seconds       = 60
  message_retention_duration = "604800s" # 7 days

  retry_policy {
    minimum_backoff = "10s"
    maximum_backoff = "300s"
  }

  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.artifacts_dlq.id
    max_delivery_attempts = 5
  }
}

# DLQ subscription consumed by DLQQuarantineHandler to copy bad artifacts to quarantine/
resource "google_pubsub_subscription" "dlq_sub" {
  name    = "scada-artifacts-dlq-sub"
  project = var.project_id
  topic   = google_pubsub_topic.artifacts_dlq.id

  ack_deadline_seconds       = 60
  message_retention_duration = "604800s"
}

# Downstream ordered subscription keyed by asset_id
resource "google_pubsub_subscription" "triage_completed_sub" {
  name    = "scada-triage-completed-sub"
  project = var.project_id
  topic   = google_pubsub_topic.triage_completed.id

  enable_message_ordering    = true
  ack_deadline_seconds       = 30
  message_retention_duration = "604800s"
}
