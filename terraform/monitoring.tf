resource "google_logging_metric" "daily_pipeline_success" {
  name        = "ecommerce_daily_pipeline_success"
  description = "Successful daily pipeline completion marker from the Airflow task log."
  filter      = "textPayload:\"DAILY PIPELINE COMPLETED SUCCESSFULLY\""

  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    unit        = "1"
  }
}

resource "google_logging_metric" "pipeline_task_failures" {
  name        = "ecommerce_pipeline_task_failures"
  description = "Failed Airflow task marker."
  filter      = "textPayload:\"STATUS: FAILED\""

  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    unit        = "1"
  }
}

resource "google_logging_metric" "data_quality_failures" {
  name        = "ecommerce_data_quality_failures"
  description = "Failed data quality task marker."
  filter      = "textPayload:\"DATA_QUALITY_FAILURE\""

  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    unit        = "1"
  }
}

resource "google_monitoring_alert_policy" "daily_pipeline_freshness" {
  display_name = "E-commerce daily pipeline freshness"
  combiner     = "OR"
  enabled      = true
  user_labels = {
    system = "ecommerce"
    signal = "freshness"
  }

  conditions {
    display_name = "No successful daily pipeline completion in 36 hours"

    condition_absent {
      filter   = "metric.type=\"logging.googleapis.com/user/ecommerce_daily_pipeline_success\""
      duration = "129600s"
      trigger {
        count = 1
      }
    }
  }

  documentation {
    content   = "Check the ecommerce_daily Airflow run, its final success marker, and the partition_status table. This alert depends on Airflow task logs being routed to Cloud Logging."
    mime_type = "text/markdown"
  }
}

resource "google_monitoring_alert_policy" "pipeline_task_failure" {
  display_name = "E-commerce pipeline task failure"
  combiner     = "OR"
  enabled      = true
  user_labels = {
    system = "ecommerce"
    signal = "pipeline-failure"
  }

  conditions {
    display_name = "At least one Airflow task failed"

    condition_threshold {
      filter          = "metric.type=\"logging.googleapis.com/user/ecommerce_pipeline_task_failures\""
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "0s"

      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_DELTA"
      }
    }
  }

  documentation {
    content   = "Open the corresponding Airflow task log, identify the first failure, and follow docs/RUNBOOK.md before retrying. This alert depends on Airflow task logs being routed to Cloud Logging."
    mime_type = "text/markdown"
  }
}

resource "google_monitoring_alert_policy" "data_quality_failure" {
  display_name = "E-commerce data quality failure"
  combiner     = "OR"
  enabled      = true
  user_labels = {
    system = "ecommerce"
    signal = "data-quality"
  }

  conditions {
    display_name = "At least one data quality task failed"

    condition_threshold {
      filter          = "metric.type=\"logging.googleapis.com/user/ecommerce_data_quality_failures\""
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "0s"

      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_DELTA"
      }
    }
  }

  documentation {
    content   = "Inspect the failed SQL assertion and the batch quarantine output. Do not publish the batch until the quality check passes. This alert depends on Airflow task logs being routed to Cloud Logging."
    mime_type = "text/markdown"
  }
}

resource "google_monitoring_dashboard" "ecommerce_pipeline" {
  dashboard_json = jsonencode({
    displayName = "E-commerce pipeline health"
    gridLayout = {
      columns = 2
      widgets = [
        {
          title = "Daily pipeline completions"
          xyChart = {
            dataSets = [{
              timeSeriesQuery = {
                timeSeriesFilter = {
                  filter = "metric.type=\"logging.googleapis.com/user/ecommerce_daily_pipeline_success\""
                  aggregation = {
                    alignmentPeriod    = "86400s"
                    perSeriesAligner   = "ALIGN_SUM"
                    crossSeriesReducer = "REDUCE_SUM"
                  }
                }
              }
              plotType = "STACKED_BAR"
            }]
            timeshiftDuration = "0s"
            yAxis             = { label = "Completions", scale = "LINEAR" }
          }
        },
        {
          title = "Pipeline task failures"
          xyChart = {
            dataSets = [{
              timeSeriesQuery = {
                timeSeriesFilter = {
                  filter = "metric.type=\"logging.googleapis.com/user/ecommerce_pipeline_task_failures\""
                  aggregation = {
                    alignmentPeriod    = "3600s"
                    perSeriesAligner   = "ALIGN_SUM"
                    crossSeriesReducer = "REDUCE_SUM"
                  }
                }
              }
              plotType = "STACKED_BAR"
            }]
            timeshiftDuration = "0s"
            yAxis             = { label = "Failed tasks", scale = "LINEAR" }
          }
        },
        {
          title = "Data quality failures"
          xyChart = {
            dataSets = [{
              timeSeriesQuery = {
                timeSeriesFilter = {
                  filter = "metric.type=\"logging.googleapis.com/user/ecommerce_data_quality_failures\""
                  aggregation = {
                    alignmentPeriod    = "3600s"
                    perSeriesAligner   = "ALIGN_SUM"
                    crossSeriesReducer = "REDUCE_SUM"
                  }
                }
              }
              plotType = "STACKED_BAR"
            }]
            timeshiftDuration = "0s"
            yAxis             = { label = "Failed checks", scale = "LINEAR" }
          }
        }
      ]
    }
  })
}

