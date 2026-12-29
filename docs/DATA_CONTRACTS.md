# Data contracts

The pipeline uses synthetic e-commerce data. The source schema and validation code under `src/` and `sql/` are authoritative; this document records the operational expectations used by the current DAGs.

| Source | Expected content | Cadence | Readiness rule | Handling |
|---|---|---|---|---|
| Orders API | Order ID, customer ID, status, amounts, currency, timestamps, source version | Hourly | Extractor completes the requested window and publishes its manifest | Retry transient API errors; preserve incomplete attempts; deduplicate by business key and source version |
| Order item files | Order/item/product keys, quantity, price, currency/date fields | Daily | File manifest and `_SUCCESS` marker agree with the uploaded files | Validate in Spark; write invalid rows to quarantine; load by batch |
| Customer files | Customer key and synthetic attributes used by the customer pipeline | Daily | Complete file bundle and manifest | Validate and deduplicate; retain customer history through SCD Type 2 |
| Product files | Product key, name, category, and price attributes | Weekly | Complete file bundle and manifest | Validate and merge product versions |
| FX rates | Currency, rate date, rate value | Daily | Valid date/currency values and complete manifest | Load to staging, then merge by currency and rate date |

## Shared rules

- Use UTC timestamps for event and update times; use a date field for the business partition.
- Every source batch has a stable batch ID, manifest, record count, and file checksums where supported.
- Consumers must ignore a batch until its completion marker is present and the manifest validates.
- Business keys identify records; source versions or update timestamps determine which correction wins.
- Invalid records go to quarantine with enough context to diagnose the failure. They are not silently discarded or merged into curated tables.
- Reprocessing the same batch must be idempotent.
- PII values are synthetic. Customer-token mappings belong in the restricted dataset and must not be copied into marts.

## Warehouse grains

- `fact_orders`: one row per order, partitioned by `order_date` and clustered by order, customer, and product identifiers.
- `fact_order_items`: one row per order item, partitioned by `first_seen_date` and clustered by order, item, and product identifiers.
- `dim_customers`: one row per customer version, partitioned by `DATE(effective_from)` and clustered by customer ID.
- `dim_products`: one row per product version, partitioned by `DATE(effective_from)` and clustered by product ID.
- `partition_status`: one row per dataset and logical date, partitioned by date and clustered by dataset name.

See the SQL DDL for the precise field types and nullability. If a source adds or changes a field, update the generator, Spark validation, staging schema, merge SQL, and this contract together; capture schema-evolution evidence before calling the change verified.
