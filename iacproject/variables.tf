variable "project_id" {
  type        = string
  default     = "your-gcp-project-id"
  description = "Target project ID under active compliance monitoring"
}

variable "region" {
  type        = string
  default     = "europe-west2"
  description = "Target region enforcing sovereign UK data residency boundaries"
}
