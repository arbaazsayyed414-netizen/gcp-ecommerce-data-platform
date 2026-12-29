resource "google_logging_metric" "daily_pipeline_success" {
  name        = "ecommerce_daily_pipeline_success"
  description = "Successful daily pipeline completion marker from the Airflow task log."
  filter      = "resource.type=\"cloud_dataproc_batch\" AND \"TRANSFORMATION COMPLETED\""

  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    unit        = "1"
  }
}

resource "google_logging_metric" "pipeline_task_failures" {
  name        = "ecommerce_pipeline_task_failures"
  description = "Failed Airflow task marker."
  filter      = "resource.type=\"cloud_dataproc_batch\" AND severity>=ERROR"

  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    unit        = "1"
  }
}

resource "google_logging_metric" "data_quality_failures" {
  name        = "ecommerce_data_quality_failures"
  description = "Failed data quality task marker."
  filter      = "resource.type=\"cloud_dataproc_batch\" AND \"RECONCILIATION FAILURE\""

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
    display_name = "No successful Spark batch in 23 hours 30 minutes"

    condition_absent {
      filter   = "resource.type=\"cloud_dataproc_batch\" AND metric.type=\"logging.googleapis.com/user/ecommerce_daily_pipeline_success\""
      duration = "84600s"
      trigger {
        count = 1
      }
    }
  }

  documentation {
    content   = "Check the daily Airflow run and partition_status table. This signal records successful Dataproc Spark transformations; it does not prove that downstream BigQuery tasks completed."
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
    display_name = "At least one Dataproc batch emitted an error"

    condition_threshold {
      filter          = "resource.type=\"cloud_dataproc_batch\" AND metric.type=\"logging.googleapis.com/user/ecommerce_pipeline_task_failures\""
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
    content   = "Inspect the Dataproc batch driver logs and follow docs/RUNBOOK.md before retrying. This signal covers Dataproc batch errors."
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
    display_name = "A Spark reconciliation check failed"

    condition_threshold {
      filter          = "resource.type=\"cloud_dataproc_batch\" AND metric.type=\"logging.googleapis.com/user/ecommerce_data_quality_failures\""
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
    content   = "Inspect the Spark reconciliation output and batch quarantine. This policy covers the Spark reconciliation marker; BigQuery SQL assertion failures remain visible in Airflow task logs."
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
          title = "Successful Spark transformations"
          xyChart = {
            dataSets = [{
              timeSeriesQuery = {
                timeSeriesFilter = {
                  filter = "resource.type=\"cloud_dataproc_batch\" AND metric.type=\"logging.googleapis.com/user/ecommerce_daily_pipeline_success\""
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
          title = "Dataproc batch errors"
          xyChart = {
            dataSets = [{
              timeSeriesQuery = {
                timeSeriesFilter = {
                  filter = "resource.type=\"cloud_dataproc_batch\" AND metric.type=\"logging.googleapis.com/user/ecommerce_pipeline_task_failures\""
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
                  filter = "resource.type=\"cloud_dataproc_batch\" AND metric.type=\"logging.googleapis.com/user/ecommerce_data_quality_failures\""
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

  # The Monitoring API adds generated name and targetAxis fields on readback.
  lifecycle {
    ignore_changes = [dashboard_json]
  }
}
