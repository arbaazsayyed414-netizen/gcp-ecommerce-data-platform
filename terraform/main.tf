locals {
  bucket_prefix = "${var.project_id}-ecommerce-${var.environment}"

  datasets = toset([
    "staging",
    "curated",
    "marts",
    "operations",
    "restricted"
  ])

  buckets = toset([
    "raw",
    "processed"
  ])
}

resource "google_storage_bucket" "data_lake" {
  for_each = local.buckets

  name                        = "${local.bucket_prefix}-${each.value}"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false

  versioning {
    enabled = false
  }

  labels = {
    project     = "ecommerce-platform"
    environment = var.environment
    layer       = each.value
  }
}

resource "google_bigquery_dataset" "datasets" {
  for_each = local.datasets

  dataset_id                 = "ecommerce_${var.environment}_${each.value}"
  friendly_name              = "E-commerce ${each.value}"
  description                = "E-commerce data platform ${each.value} layer"
  location                   = var.region
  delete_contents_on_destroy = false

  labels = {
    project     = "ecommerce-platform"
    environment = var.environment
    layer       = each.value
  }
}
