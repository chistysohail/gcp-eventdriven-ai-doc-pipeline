# Guarded by var.manage_firestore_database (default false) so Terraform does not collide with an
# existing (default) Firestore database in the shared GCP portfolio project.
resource "google_firestore_database" "default" {
  count       = var.manage_firestore_database ? 1 : 0
  project     = var.project_id
  name        = "(default)"
  location_id = var.region
  type        = "FIRESTORE_NATIVE"

  depends_on = [google_project_service.enabled]
}
