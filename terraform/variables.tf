variable "aiven_api_token" {
  description = "Aiven API Token"
  type        = string
  sensitive   = true
}

variable "project_name" {
  description = "Aiven Project Name"
  type        = string
  default     = "smould1011-6525"
}
