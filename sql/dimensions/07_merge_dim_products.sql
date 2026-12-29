DECLARE target_table STRING DEFAULT
  'ecommerce-de-assessment.ecommerce_dev_curated.dim_products';

CREATE TEMP TABLE product_actions AS
WITH source AS (
  SELECT *
  FROM `ecommerce-de-assessment.ecommerce_dev_staging.products_silver_load`
  WHERE batch_id = @batch_id
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY product_id
    ORDER BY source_version DESC, source_updated_at DESC, loaded_at DESC
  ) = 1
),
classified AS (
  SELECT
    S.*,
    T.effective_from AS old_effective_from,
    CASE
      WHEN T.product_id IS NULL THEN 'INSERT'
      WHEN S.source_version < T.source_version
        OR (
          S.source_version = T.source_version
          AND S.source_updated_at < T.source_updated_at
        ) THEN 'STALE'
      WHEN
        S.source_version = T.source_version
        AND S.source_updated_at = T.source_updated_at
        AND (
          T.product_name IS DISTINCT FROM S.product_name
          OR T.category IS DISTINCT FROM S.category
          OR T.unit_price IS DISTINCT FROM S.unit_price
          OR JSON_VALUE(T.source_payload, '$.sku')
             IS DISTINCT FROM S.sku
          OR JSON_VALUE(T.source_payload, '$.currency')
             IS DISTINCT FROM S.currency
          OR SAFE_CAST(
            JSON_VALUE(T.source_payload, '$.stock_quantity') AS INT64
          ) IS DISTINCT FROM S.stock_quantity
        ) THEN 'CONFLICT'
      WHEN
        T.product_name IS DISTINCT FROM S.product_name
        OR T.category IS DISTINCT FROM S.category
        OR T.unit_price IS DISTINCT FROM S.unit_price
        OR JSON_VALUE(T.source_payload, '$.sku')
           IS DISTINCT FROM S.sku
        OR JSON_VALUE(T.source_payload, '$.currency')
           IS DISTINCT FROM S.currency
        OR SAFE_CAST(
          JSON_VALUE(T.source_payload, '$.stock_quantity') AS INT64
        ) IS DISTINCT FROM S.stock_quantity
      THEN 'CHANGE'
      WHEN S.source_version > T.source_version
        OR S.source_updated_at > T.source_updated_at
      THEN 'METADATA_ONLY'
      ELSE 'REPLAY'
    END AS action
  FROM source S
  LEFT JOIN `ecommerce-de-assessment.ecommerce_dev_curated.dim_products` T
    ON S.product_id = T.product_id
    AND T.is_current = TRUE
)
SELECT * FROM classified;

ASSERT NOT EXISTS (
  SELECT 1 FROM product_actions
  WHERE action = 'CONFLICT'
) AS 'Conflicting product payload for identical source version';

ASSERT NOT EXISTS (
  SELECT 1
  FROM product_actions
  WHERE action = 'CHANGE'
    AND source_updated_at <= old_effective_from
) AS 'Product change timestamp overlaps existing SCD interval';

BEGIN TRANSACTION;

UPDATE `ecommerce-de-assessment.ecommerce_dev_curated.dim_products` T
SET
  effective_to = S.source_updated_at,
  is_current = FALSE
FROM product_actions S
WHERE T.product_id = S.product_id
  AND T.is_current = TRUE
  AND S.action = 'CHANGE';

UPDATE `ecommerce-de-assessment.ecommerce_dev_curated.dim_products` T
SET
  source_version = S.source_version,
  source_updated_at = S.source_updated_at
FROM product_actions S
WHERE T.product_id = S.product_id
  AND T.is_current = TRUE
  AND S.action = 'METADATA_ONLY';

INSERT INTO `ecommerce-de-assessment.ecommerce_dev_curated.dim_products`
(
  product_id,
  product_name,
  category,
  unit_price,
  source_payload,
  record_hash,
  effective_from,
  effective_to,
  is_current,
  created_at,
  source_version,
  source_updated_at
)
SELECT
  product_id,
  product_name,
  category,
  unit_price,
  TO_JSON_STRING(STRUCT(
    product_id,
    product_name,
    category,
    sku,
    unit_price AS list_price,
    currency,
    stock_quantity,
    source_version AS version,
    source_updated_at AS updated_at
  )),
  TO_HEX(SHA256(TO_JSON_STRING(STRUCT(
    product_name,
    category,
    sku,
    unit_price,
    currency,
    stock_quantity
  )))),
  source_updated_at,
  NULL,
  TRUE,
  CURRENT_TIMESTAMP(),
  source_version,
  source_updated_at
FROM product_actions
WHERE action IN ('INSERT', 'CHANGE');

COMMIT TRANSACTION;

SELECT action, COUNT(*) AS products
FROM product_actions
GROUP BY action
ORDER BY action;
