DECLARE batch_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP();

-- ==========================================
-- CUSTOMER SOURCE
-- ==========================================

CREATE TEMP TABLE customer_source AS
WITH raw_source AS (
    SELECT TO_JSON_STRING(s) AS payload
    FROM
        `ecommerce-de-assessment.ecommerce_dev_staging.customers_source` s
),
parsed AS (
    SELECT
        JSON_VALUE(payload, '$.customer_id') AS customer_id,

        COALESCE(
            JSON_VALUE(payload, '$.customer_name'),
            JSON_VALUE(payload, '$.name')
        ) AS customer_name,

        JSON_VALUE(payload, '$.email') AS email,
        JSON_VALUE(payload, '$.phone') AS phone,
        JSON_VALUE(payload, '$.address') AS address,
        JSON_VALUE(payload, '$.city') AS city,

        SAFE_CAST(
            JSON_VALUE(payload, '$.registration_date')
            AS DATE
        ) AS registration_date,

        SAFE_CAST(
            JSON_VALUE(payload, '$.version')
            AS INT64
        ) AS source_version,

        SAFE_CAST(
            COALESCE(
                JSON_VALUE(payload, '$.updated_at'),
                JSON_VALUE(payload, '$.updated_ts')
            ) AS TIMESTAMP
        ) AS source_updated_at,

        TO_HEX(SHA256(payload)) AS record_hash
    FROM raw_source
)
SELECT * EXCEPT(source_version, source_updated_at)
FROM parsed
WHERE customer_id IS NOT NULL
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY customer_id
    ORDER BY
        source_version DESC,
        source_updated_at DESC,
        record_hash DESC
) = 1;

-- ==========================================
-- PRODUCT SOURCE
-- ==========================================

CREATE TEMP TABLE product_source AS
WITH raw_source AS (
    SELECT TO_JSON_STRING(s) AS payload
    FROM
        `ecommerce-de-assessment.ecommerce_dev_staging.products_source` s
),
parsed AS (
    SELECT
        JSON_VALUE(payload, '$.product_id') AS product_id,

        COALESCE(
            JSON_VALUE(payload, '$.product_name'),
            JSON_VALUE(payload, '$.name')
        ) AS product_name,

        JSON_VALUE(payload, '$.category') AS category,

        SAFE_CAST(
            COALESCE(
                JSON_VALUE(payload, '$.unit_price'),
                JSON_VALUE(payload, '$.price'),
                JSON_VALUE(payload, '$.list_price')
            ) AS NUMERIC
        ) AS unit_price,

        payload AS source_payload,

        SAFE_CAST(
            JSON_VALUE(payload, '$.version')
            AS INT64
        ) AS source_version,

        SAFE_CAST(
            COALESCE(
                JSON_VALUE(payload, '$.updated_at'),
                JSON_VALUE(payload, '$.updated_ts')
            ) AS TIMESTAMP
        ) AS source_updated_at,

        TO_HEX(SHA256(payload)) AS record_hash
    FROM raw_source
)
SELECT * EXCEPT(source_version, source_updated_at)
FROM parsed
WHERE product_id IS NOT NULL
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY product_id
    ORDER BY
        source_version DESC,
        source_updated_at DESC,
        record_hash DESC
) = 1;

-- ==========================================
-- IDENTIFY NEW OR CHANGED CUSTOMERS
-- ==========================================

CREATE TEMP TABLE customer_changes AS
SELECT s.*
FROM customer_source s
LEFT JOIN
    `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers` t
ON s.customer_id = t.customer_id
AND t.is_current = TRUE
WHERE t.customer_id IS NULL
   OR s.record_hash != t.record_hash;

-- ==========================================
-- IDENTIFY NEW OR CHANGED PRODUCTS
-- ==========================================

CREATE TEMP TABLE product_changes AS
SELECT s.*
FROM product_source s
LEFT JOIN
    `ecommerce-de-assessment.ecommerce_dev_curated.dim_products` t
ON s.product_id = t.product_id
AND t.is_current = TRUE
WHERE t.product_id IS NULL
   OR s.record_hash != t.record_hash;

-- ==========================================
-- TRANSACTIONAL SCD TYPE 2 LOAD
-- ==========================================

BEGIN TRANSACTION;

-- Expire previous customer versions

UPDATE
    `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers` t
SET
    effective_to = batch_ts,
    is_current = FALSE
WHERE t.is_current = TRUE
AND EXISTS (
    SELECT 1
    FROM customer_changes c
    WHERE c.customer_id = t.customer_id
);

-- Insert new current customer versions

INSERT INTO
    `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers`
(
    customer_id,
    customer_name,
    email,
    phone,
    address,
    city,
    registration_date,
    record_hash,
    effective_from,
    effective_to,
    is_current,
    created_at
)
SELECT
    customer_id,
    customer_name,
    email,
    phone,
    address,
    city,
    registration_date,
    record_hash,
    batch_ts,
    NULL,
    TRUE,
    batch_ts
FROM customer_changes;

-- Expire previous product versions

UPDATE
    `ecommerce-de-assessment.ecommerce_dev_curated.dim_products` t
SET
    effective_to = batch_ts,
    is_current = FALSE
WHERE t.is_current = TRUE
AND EXISTS (
    SELECT 1
    FROM product_changes p
    WHERE p.product_id = t.product_id
);

-- Insert new current product versions

INSERT INTO
    `ecommerce-de-assessment.ecommerce_dev_curated.dim_products`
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
    created_at
)
SELECT
    product_id,
    product_name,
    category,
    unit_price,
    source_payload,
    record_hash,
    batch_ts,
    NULL,
    TRUE,
    batch_ts
FROM product_changes;

COMMIT TRANSACTION;

-- ==========================================
-- LOAD METRICS
-- ==========================================

SELECT
    'customers' AS dimension_name,
    (SELECT COUNT(*) FROM customer_source) AS source_records,
    (SELECT COUNT(*) FROM customer_changes) AS inserted_versions

UNION ALL

SELECT
    'products' AS dimension_name,
    (SELECT COUNT(*) FROM product_source) AS source_records,
    (SELECT COUNT(*) FROM product_changes) AS inserted_versions;
