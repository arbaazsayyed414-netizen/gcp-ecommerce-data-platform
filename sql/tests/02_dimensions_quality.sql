DECLARE duplicate_current_customers INT64;
DECLARE duplicate_current_products INT64;
DECLARE invalid_customer_dates INT64;
DECLARE invalid_product_dates INT64;
DECLARE current_customer_count INT64;
DECLARE current_product_count INT64;

SET duplicate_current_customers = (
    SELECT COUNT(*)
    FROM (
        SELECT customer_id
        FROM
            `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers`
        WHERE is_current = TRUE
        GROUP BY customer_id
        HAVING COUNT(*) > 1
    )
);

SET duplicate_current_products = (
    SELECT COUNT(*)
    FROM (
        SELECT product_id
        FROM
            `ecommerce-de-assessment.ecommerce_dev_curated.dim_products`
        WHERE is_current = TRUE
        GROUP BY product_id
        HAVING COUNT(*) > 1
    )
);

SET invalid_customer_dates = (
    SELECT COUNT(*)
    FROM
        `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers`
    WHERE
        (is_current = TRUE AND effective_to IS NOT NULL)
        OR
        (is_current = FALSE AND effective_to IS NULL)
        OR
        (effective_to IS NOT NULL
         AND effective_to < effective_from)
);

SET invalid_product_dates = (
    SELECT COUNT(*)
    FROM
        `ecommerce-de-assessment.ecommerce_dev_curated.dim_products`
    WHERE
        (is_current = TRUE AND effective_to IS NOT NULL)
        OR
        (is_current = FALSE AND effective_to IS NULL)
        OR
        (effective_to IS NOT NULL
         AND effective_to < effective_from)
);

SET current_customer_count = (
    SELECT COUNT(*)
    FROM
        `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers`
    WHERE is_current = TRUE
);

SET current_product_count = (
    SELECT COUNT(*)
    FROM
        `ecommerce-de-assessment.ecommerce_dev_curated.dim_products`
    WHERE is_current = TRUE
);

ASSERT current_customer_count > 0
    AS 'Customer dimension is empty';

ASSERT current_product_count > 0
    AS 'Product dimension is empty';

ASSERT duplicate_current_customers = 0
    AS 'Duplicate current customer versions';

ASSERT duplicate_current_products = 0
    AS 'Duplicate current product versions';

ASSERT invalid_customer_dates = 0
    AS 'Invalid customer SCD validity dates';

ASSERT invalid_product_dates = 0
    AS 'Invalid product SCD validity dates';

SELECT
    current_customer_count,
    current_product_count,
    duplicate_current_customers,
    duplicate_current_products,
    invalid_customer_dates,
    invalid_product_dates,
    'PASSED' AS quality_status;
