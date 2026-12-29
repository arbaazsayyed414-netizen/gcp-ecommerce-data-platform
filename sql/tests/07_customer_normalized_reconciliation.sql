WITH source AS (
    SELECT
        customer_id,
        customer_name,
        email,
        REGEXP_REPLACE(phone, r'[^0-9]', '') AS phone,
        address,
        city,
        registration_date,
        source_version,
        source_updated_at
    FROM
        `ecommerce-de-assessment.ecommerce_dev_staging.customers_silver_load`
    WHERE batch_id = @batch_id
),

target AS (
    SELECT
        customer_id,
        customer_name,
        email,
        REGEXP_REPLACE(phone, r'[^0-9]', '') AS phone,
        address,
        city,
        registration_date
    FROM
        `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers`
    WHERE is_current = TRUE
),

comparison AS (
    SELECT
        s.customer_id,

        t.customer_id IS NOT NULL AS existing_customer,

        (
            s.customer_name IS NOT DISTINCT FROM t.customer_name
            AND s.email IS NOT DISTINCT FROM t.email
            AND s.phone IS NOT DISTINCT FROM t.phone
            AND s.address IS NOT DISTINCT FROM t.address
            AND s.city IS NOT DISTINCT FROM t.city
            AND s.registration_date
                IS NOT DISTINCT FROM t.registration_date
        ) AS business_attributes_match

    FROM source s
    LEFT JOIN target t USING (customer_id)
)

SELECT
    COUNT(*) AS incoming_customers,

    COUNTIF(existing_customer)
        AS existing_customers,

    COUNTIF(NOT existing_customer)
        AS new_customers,

    COUNTIF(
        existing_customer
        AND business_attributes_match
    ) AS unchanged_customers,

    COUNTIF(
        existing_customer
        AND NOT business_attributes_match
    ) AS genuinely_changed_customers

FROM comparison;
