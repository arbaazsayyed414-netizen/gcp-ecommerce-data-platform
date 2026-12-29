ALTER TABLE `ecommerce-de-assessment.ecommerce_dev_curated.dim_products`
ADD COLUMN IF NOT EXISTS source_version INT64;

ALTER TABLE `ecommerce-de-assessment.ecommerce_dev_curated.dim_products`
ADD COLUMN IF NOT EXISTS source_updated_at TIMESTAMP;

BEGIN TRANSACTION;

UPDATE `ecommerce-de-assessment.ecommerce_dev_curated.dim_products` d
SET
  source_version = s.version,
  source_updated_at = s.updated_at
FROM `ecommerce-de-assessment.ecommerce_dev_staging.products_source` s
WHERE d.product_id = s.product_id
  AND d.is_current
  AND d.source_version IS NULL
  AND d.source_updated_at IS NULL
  AND d.product_name IS NOT DISTINCT FROM s.product_name
  AND d.category IS NOT DISTINCT FROM s.category
  AND d.unit_price IS NOT DISTINCT FROM CAST(s.list_price AS NUMERIC);

ASSERT (
  SELECT COUNT(*) = 5000
  FROM `ecommerce-de-assessment.ecommerce_dev_curated.dim_products`
  WHERE is_current
    AND source_version IS NOT NULL
    AND source_updated_at IS NOT NULL
) AS 'Product metadata bootstrap failed';

COMMIT TRANSACTION;
