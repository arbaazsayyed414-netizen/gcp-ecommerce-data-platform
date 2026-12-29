CREATE TABLE IF NOT EXISTS
  `ecommerce-de-assessment.ecommerce_dev_staging.products_silver_load`
(
  product_id STRING,
  product_name STRING,
  category STRING,
  sku STRING,
  unit_price NUMERIC,
  currency STRING,
  stock_quantity INT64,
  source_version INT64,
  source_updated_at TIMESTAMP,
  logical_date DATE NOT NULL,
  batch_id STRING NOT NULL,
  loaded_at TIMESTAMP NOT NULL
)
PARTITION BY logical_date
CLUSTER BY batch_id, product_id;
