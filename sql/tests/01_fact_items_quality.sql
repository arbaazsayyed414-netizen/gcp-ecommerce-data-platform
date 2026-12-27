DECLARE total_rows INT64;
DECLARE distinct_keys INT64;
DECLARE invalid_amounts INT64;
DECLARE invalid_quantities INT64;
DECLARE null_business_keys INT64;

SET (
    total_rows,
    invalid_amounts,
    invalid_quantities,
    null_business_keys
) = (
    SELECT AS STRUCT
        COUNT(*),
        COUNTIF(amount_usd IS NULL OR amount_usd < 0),
        COUNTIF(quantity IS NULL OR quantity <= 0),
        COUNTIF(order_id IS NULL OR item_id IS NULL)
    FROM
        `ecommerce-de-assessment.ecommerce_dev_curated.fact_order_items`
);

SET distinct_keys = (
    SELECT COUNT(*)
    FROM (
        SELECT DISTINCT order_id, item_id
        FROM
            `ecommerce-de-assessment.ecommerce_dev_curated.fact_order_items`
    )
);

ASSERT total_rows > 0
    AS 'Fact table must not be empty';

ASSERT total_rows = distinct_keys
    AS 'Duplicate business keys detected';

ASSERT invalid_amounts = 0
    AS 'Invalid USD amounts detected';

ASSERT invalid_quantities = 0
    AS 'Invalid quantities detected';

ASSERT null_business_keys = 0
    AS 'Null business keys detected';

SELECT
    total_rows AS total_records,
    distinct_keys AS unique_items,
    invalid_amounts,
    invalid_quantities,
    null_business_keys,
    'PASSED' AS quality_status;
