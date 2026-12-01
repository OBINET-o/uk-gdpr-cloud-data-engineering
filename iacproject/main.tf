terraform {
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 5.0"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

resource "google_storage_bucket" "raw_landing_bucket" {
  name                        = "uk-compliance-raw-landing-${var.project_id}"
  location                    = "EUROPE-WEST2"
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  force_destroy               = true

  lifecycle_rule {
    action {
      type = "Delete"
    }

    condition {
      age = 90
    }
  }
}

resource "google_storage_bucket" "quarantine_bucket" {
  name                        = "uk-compliance-quarantine-${var.project_id}"
  location                    = "EUROPE-WEST2"
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  force_destroy               = true
}

resource "google_bigquery_dataset" "governance_warehouse" {
  dataset_id                 = "security_governance_warehouse"
  location                   = "europe-west2"
  description                = "Sovereign analytical warehouse under continuous automated policy enforcement"
  delete_contents_on_destroy = true
}
