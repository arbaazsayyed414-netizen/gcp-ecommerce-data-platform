CREATE TEMP TABLE vault_source AS
SELECT
    m.customer_token,
    s.customer_name,
    s.email,
    REGEXP_REPLACE(s.phone, r'[^0-9]', '') AS phone,
    s.address,
    s.city,
    s.source_version,
    s.source_updated_at
FROM
    `ecommerce-de-assessment.ecommerce_dev_staging.customers_silver_load` s
JOIN
    `ecommerce-de-assessment.ecommerce_dev_restricted.customer_token_mapping` m
USING (customer_id)
WHERE s.batch_id = @batch_id;

ASSERT (
    SELECT COUNT(*) > 0
    FROM vault_source
) AS 'Empty vault batch';

ASSERT (
    SELECT COUNT(*) = COUNT(DISTINCT customer_token)
    FROM vault_source
) AS 'Missing or duplicate customer tokens';

ASSERT (
    SELECT COUNT(*) = (
        SELECT COUNT(*)
        FROM `ecommerce-de-assessment.ecommerce_dev_staging.customers_silver_load`
        WHERE batch_id = @batch_id
    )
    FROM vault_source
) AS 'Token coverage does not match customer batch';


CREATE TEMP TABLE eligible_vault_source AS
SELECT s.*
FROM vault_source s
LEFT JOIN
    `ecommerce-de-assessment.ecommerce_dev_restricted.customer_token_mapping` m
    USING (customer_token)
LEFT JOIN
    `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers` d
    ON d.customer_id = m.customer_id
    AND d.is_current = TRUE
WHERE
    d.customer_id IS NULL
    OR (
        (
            s.source_version > d.source_version
            OR (
                s.source_version = d.source_version
                AND s.source_updated_at > d.source_updated_at
            )
        )
        AND s.source_updated_at > d.effective_from
    );

BEGIN TRANSACTION;

-- Preserve previous PII before overwriting the current vault.
INSERT INTO
    `ecommerce-de-assessment.ecommerce_dev_restricted.customer_pii_history`
(
    customer_token,
    effective_from,
    effective_to,
    customer_name,
    email,
    phone,
    address,
    city,
    archived_at
)
SELECT
    v.customer_token,
    d.effective_from,
    s.source_updated_at,
    v.customer_name,
    v.email,
    v.phone,
    v.address,
    v.city,
    CURRENT_TIMESTAMP()
FROM eligible_vault_source s
JOIN
    `ecommerce-de-assessment.ecommerce_dev_restricted.customer_pii_vault` v
    USING (customer_token)
JOIN
    `ecommerce-de-assessment.ecommerce_dev_restricted.customer_token_mapping` m
    USING (customer_token)
JOIN
    `ecommerce-de-assessment.ecommerce_dev_curated.dim_customers` d
    ON d.customer_id = m.customer_id
    AND d.is_current = TRUE
WHERE (
       v.customer_name IS DISTINCT FROM s.customer_name
    OR v.email IS DISTINCT FROM s.email
    OR v.phone IS DISTINCT FROM s.phone
    OR v.address IS DISTINCT FROM s.address
    OR v.city IS DISTINCT FROM s.city
)
AND NOT EXISTS (
    SELECT 1
    FROM `ecommerce-de-assessment.ecommerce_dev_restricted.customer_pii_history` h
    WHERE h.customer_token = v.customer_token
      AND h.effective_from = d.effective_from
);


MERGE
    `ecommerce-de-assessment.ecommerce_dev_restricted.customer_pii_vault` T
USING eligible_vault_source S
ON T.customer_token = S.customer_token

WHEN MATCHED
    AND S.source_version >= COALESCE(T.source_version, -1)
THEN UPDATE SET
    customer_name = S.customer_name,
    email = S.email,
    phone = S.phone,
    address = S.address,
    city = S.city,
    source_version = S.source_version,
    vault_updated_at = CURRENT_TIMESTAMP()

WHEN NOT MATCHED THEN
INSERT (
    customer_token,
    customer_name,
    email,
    phone,
    address,
    city,
    source_version,
    vault_updated_at
)
VALUES (
    S.customer_token,
    S.customer_name,
    S.email,
    S.phone,
    S.address,
    S.city,
    S.source_version,
    CURRENT_TIMESTAMP()
);

ASSERT (
    SELECT COUNT(*) = COUNT(DISTINCT customer_token)
    FROM `ecommerce-de-assessment.ecommerce_dev_restricted.customer_pii_vault`
) AS 'Duplicate vault tokens';

COMMIT TRANSACTION;
