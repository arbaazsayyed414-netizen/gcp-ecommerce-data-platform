MERGE
`ecommerce-de-assessment.ecommerce_dev_curated.fact_orders` T
USING (
    SELECT *
    FROM `ecommerce-de-assessment.ecommerce_dev_staging.orders`
    WHERE batch_id = @batch_id
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY order_id
        ORDER BY
            source_version DESC,
            source_updated_at DESC,
            processed_at DESC
    ) = 1
) S
ON T.order_id = S.order_id

WHEN MATCHED
    AND S.record_hash != T.record_hash
    AND (
        S.source_version > T.source_version
        OR (
            S.source_version = T.source_version
            AND (
    S.source_updated_at > T.source_updated_at
    OR (
        T.source_updated_at IS NULL
        AND S.source_updated_at IS NOT NULL
    )
)
        )
    )
THEN UPDATE SET
    customer_id = S.customer_id,
    product_id = S.product_id,
    quantity = S.quantity,
    unit_price = S.unit_price,
    total_amount = S.total_amount,
    currency = S.currency,
    order_status = S.order_status,
    order_timestamp = S.order_timestamp,
    order_date = S.order_date,
    source_updated_at = S.source_updated_at,
    source_version = S.source_version,
    source = S.source,
    source_payload = S.source_payload,
    record_hash = S.record_hash,
    batch_id = S.batch_id,
    processed_at = S.processed_at,
    last_updated_at = CURRENT_TIMESTAMP()

WHEN NOT MATCHED THEN
INSERT (
    order_id,
    customer_id,
    product_id,
    quantity,
    unit_price,
    total_amount,
    currency,
    order_status,
    order_timestamp,
    order_date,
    source_updated_at,
    source_version,
    source,
    source_payload,
    record_hash,
    batch_id,
    processed_at,
    first_seen_at,
    last_updated_at
)
VALUES (
    S.order_id,
    S.customer_id,
    S.product_id,
    S.quantity,
    S.unit_price,
    S.total_amount,
    S.currency,
    S.order_status,
    S.order_timestamp,
    S.order_date,
    S.source_updated_at,
    S.source_version,
    S.source,
    S.source_payload,
    S.record_hash,
    S.batch_id,
    S.processed_at,
    CURRENT_TIMESTAMP(),
    CURRENT_TIMESTAMP()
);

SELECT @@row_count AS affected_rows;
