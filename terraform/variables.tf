variable "aiven_api_token" {
  description = "Aiven API Token"
  type        = string
  sensitive   = true
}

variable "project_name" {
  description = "Aiven Project Name"
  type        = string
}

variable "cloud_name" {
  description = "Cloud and region (e.g., google-us-east1)"
  type        = string
  default     = "google-us-east1"
}
