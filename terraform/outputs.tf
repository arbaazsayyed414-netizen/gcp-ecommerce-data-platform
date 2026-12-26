output "bucket_names" {
  description = "GCS data lake bucket names"

  value = {
    for key, bucket in google_storage_bucket.data_lake :
    key => bucket.name
  }
}

output "bigquery_datasets" {
  description = "BigQuery dataset IDs"

  value = {
    for key, dataset in google_bigquery_dataset.datasets :
    key => dataset.dataset_id
  }
}
