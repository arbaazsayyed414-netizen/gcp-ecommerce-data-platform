CREATE TABLE IF NOT EXISTS
  `ecommerce-de-assessment.ecommerce_dev_operations.partition_status`
(
  dataset_name STRING NOT NULL,
  partition_date DATE NOT NULL,
  status STRING NOT NULL,
  last_refresh_time TIMESTAMP NOT NULL,
  row_count INT64,
  data_quality STRING,
  pipeline_run_id STRING
)
PARTITION BY partition_date
CLUSTER BY dataset_name;
