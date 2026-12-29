# Customer Pipeline - E2E Testing

Tested on: 28 December 2026

Processed 200,000 customer records through the complete pipeline:

GCS (CSV) -> Airflow -> Dataproc (PySpark) -> GCS (Parquet)
-> BigQuery Staging -> Customer Dimension (SCD2)

All four Airflow tasks completed successfully.

Reprocessed the same customer snapshot to verify idempotency.

| Metric | Before | After |
|---|---:|---:|
| Total records | 200,000 | 200,000 |
| Unique customers | 200,000 | 200,000 |
| Current records | 200,000 | 200,000 |
| Historical records | 0 | 0 |

The before and after fingerprints matched. No duplicate
records or unnecessary history were created.

New, updated and stale customer scenarios were tested
separately using SQL rollback transactions. Full E2E
testing for these scenarios is still pending.

Evidence: before.json and after.json.
