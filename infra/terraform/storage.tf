resource "google_storage_bucket" "scada_artifacts" {
  name                        = "${var.project_id}-scada-artifacts"
  project                     = var.project_id
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true

  # Versioning preserves immutable object generations for Firestore idempotency locks
  versioning {
    enabled = true
  }

  # Cost-safety lifecycle rule: auto-expire artifacts after object_ttl_days (default 7)
  lifecycle_rule {
    condition {
      age = var.object_ttl_days
    }
    action {
      type = "Delete"
    }
  }

  depends_on = [google_project_service.enabled]
}

# Emit OBJECT_FINALIZE notifications ONLY for incoming/ uploads to avoid recursive loops on processed/ or quarantine/
resource "google_storage_notification" "incoming_finalize" {
  bucket             = google_storage_bucket.scada_artifacts.name
  payload_format     = "JSON_API_V1"
  topic              = google_pubsub_topic.artifacts_ingest.id
  event_types        = ["OBJECT_FINALIZE"]
  object_name_prefix = "incoming/"

  depends_on = [google_pubsub_topic_iam_member.gcs_service_agent_publisher]
}
