variable "project_id" {
  description = "GCP Project ID"
  type        = string
  default     = "project-05778878-b8ca-4804-b1f"
}

variable "region" {
  description = "GCP region for regional resources"
  type        = string
  default     = "us-central1"
}

variable "deploy_cloud_run" {
  description = "Whether to provision Cloud Run services for Service A and Service B (kept false by default for cost safety)"
  type        = bool
  default     = false
}

variable "manage_firestore_database" {
  description = "Whether Terraform should create/manage the (default) Firestore Native database"
  type        = bool
  default     = false
}

variable "object_ttl_days" {
  description = "Lifecycle TTL (days) for automatic object cleanup in the SCADA artifacts bucket"
  type        = number
  default     = 7
}

variable "max_instance_count" {
  description = "Hard Cloud Run cost-safety cap (max_instance_count <= 2)"
  type        = number
  default     = 2

  validation {
    condition     = var.max_instance_count >= 1 && var.max_instance_count <= 2
    error_message = "Cost guardrail: max_instance_count must be between 1 and 2."
  }
}

variable "dotnet_api_image" {
  description = "Container image URI for Service A (.NET 10 Ingestion API) when deploy_cloud_run = true"
  type        = string
  default     = "us-central1-docker.pkg.dev/project-05778878-b8ca-4804-b1f/scada-pipeline/dotnet-ingestion-api:latest"
}

variable "python_worker_image" {
  description = "Container image URI for Service B (Python 3.12 Async Worker) when deploy_cloud_run = true"
  type        = string
  default     = "us-central1-docker.pkg.dev/project-05778878-b8ca-4804-b1f/scada-pipeline/python-ai-worker:latest"
}
