output "raw_landing_bucket" {
  value = google_storage_bucket.raw_landing_bucket.name
}

output "quarantine_bucket" {
  value = google_storage_bucket.quarantine_bucket.name
}

output "bigquery_dataset" {
  value = google_bigquery_dataset.governance_warehouse.dataset_id
}
