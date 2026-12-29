MERGE
  `ecommerce-de-assessment.ecommerce_dev_curated.fact_order_items` AS T
USING (
    SELECT
        order_id,
        item_id,
        product_id,
        quantity_num AS quantity,
        unit_price_num AS unit_price,
        currency,
        amount_local,
        rate_num AS fx_rate,
        amount_usd,
        version_num AS source_version,
        updated_ts AS source_updated_at,
        DATE(logical_date) AS logical_date
    FROM
      `ecommerce-de-assessment.ecommerce_dev_staging.items_silver_load`
    WHERE batch_id = @batch_id
      AND order_id IS NOT NULL
        AND item_id IS NOT NULL
        AND version_num IS NOT NULL
        AND updated_ts IS NOT NULL
        AND amount_usd IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY order_id, item_id
        ORDER BY
            version_num DESC,
            updated_ts DESC,
            processing_timestamp DESC
    ) = 1
) AS S

ON T.order_id = S.order_id
AND T.item_id = S.item_id

WHEN MATCHED AND (
    S.source_version > T.source_version
    OR (
        S.source_version = T.source_version
        AND S.source_updated_at > T.source_updated_at
    )
)
THEN UPDATE SET
    product_id = S.product_id,
    quantity = S.quantity,
    unit_price = S.unit_price,
    currency = S.currency,
    amount_local = S.amount_local,
    fx_rate = S.fx_rate,
    amount_usd = S.amount_usd,
    source_version = S.source_version,
    source_updated_at = S.source_updated_at,
    last_logical_date = S.logical_date,
    updated_at = CURRENT_TIMESTAMP()

WHEN NOT MATCHED THEN
    INSERT (
        order_id,
        item_id,
        product_id,
        quantity,
        unit_price,
        currency,
        amount_local,
        fx_rate,
        amount_usd,
        source_version,
        source_updated_at,
        first_seen_date,
        last_logical_date,
        created_at,
        updated_at
    )
    VALUES (
        S.order_id,
        S.item_id,
        S.product_id,
        S.quantity,
        S.unit_price,
        S.currency,
        S.amount_local,
        S.fx_rate,
        S.amount_usd,
        S.source_version,
        S.source_updated_at,
        S.logical_date,
        S.logical_date,
        CURRENT_TIMESTAMP(),
        CURRENT_TIMESTAMP()
    );
