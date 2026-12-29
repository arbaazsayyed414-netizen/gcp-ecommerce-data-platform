# Daily pipeline replay idempotency test

## Scenario
Replay the downstream tasks of an already successful daily
Airflow run using the same batch ID and Spark output.

## Business date
2026-12-27

## Batch ID
items-df8bb96d33b2a3ce9e3d

## Tasks replayed
- BigQuery staging load
- Incremental curated MERGE
- Analytical mart refresh
- Data quality validation
- Pipeline metrics publication

## Validation results

| Metric | Before | After |
|---|---:|---:|
| Total staging rows | 23230 | 23230 |
| Batch staging rows | 11615 | 11615 |
| Total curated rows | 11615 | 11615 |
| Curated checksum | 87873516064841879591 | 87873516064841879591 |
| Batch checksum | -157829685885394670838 | -157829685885394670838 |

## Result
PASSED.

All five checks remained unchanged. No additional staging
rows or curated content changes were detected.

## Scope
This test validates downstream replay idempotency for an
existing batch. Full source regeneration and late-arriving
correction scenarios require separate validation.
