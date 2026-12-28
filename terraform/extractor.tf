resource "google_cloud_run_v2_job" "api_extractor" {
  name     = "ecommerce-api-extractor"
  location = var.region
  project  = var.project_id

  template {
    task_count  = 1
    parallelism = 1

    template {
      max_retries     = 0
      timeout         = "3600s"
      service_account = "776352586663-compute@developer.gserviceaccount.com"

      containers {
        image = "gcr.io/${var.project_id}/ecommerce-api-extractor:latest"

        resources {
          limits = {
            cpu    = "1"
            memory = "1Gi"
          }
        }

        env {
          name  = "SOURCE_API_URL"
          value = "https://ecommerce-source-api-jaxv2lqaqq-uc.a.run.app"
        }

        env {
          name  = "RAW_BUCKET"
          value = "${var.project_id}-ecommerce-${var.environment}-raw"
        }

        env {
          name  = "AUTH_MODE"
          value = "iam"
        }

        env {
          name  = "PAGE_SIZE"
          value = "1000"
        }

        env {
          name  = "MAX_RETRIES"
          value = "8"
        }

        env {
          name  = "REQUEST_TIMEOUT"
          value = "30"
        }

        env {
          name  = "WINDOW_START_PARAM"
          value = "start_time"
        }

        env {
          name  = "WINDOW_END_PARAM"
          value = "end_time"
        }
      }
    }
  }
}

output "api_extractor_job" {
  value = google_cloud_run_v2_job.api_extractor.name
}
