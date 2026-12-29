# Customer SCD2 classification check

## Run details

- BigQuery project: `ecommerce-de-assessment`
- Script: `sql/tests/08_customer_scd2_scenario_test.sql`
- Input staging batch: `items-1d59d45a2bb6be541ccd`
- Apply parameter: `false`
- BigQuery script job: `bqjob_r595e5db1a455e475_000001a2c3481646_1`

## Result

The transaction completed and rolled back. The scenario fixture produced the expected classifications:

| Action | Rows |
|---|---:|
| CHANGE | 1 |
| INSERT | 1 |
| METADATA_ONLY | 1 |
| REPLAY | 1 |
| STALE | 1 |

All post-DML assertions passed inside the transaction. The final dimension query reported 200,927 total versions, 200,000 distinct customers, 200,000 current rows, and 927 historical rows after rollback.

No dimension changes were committed by this check.

## Limit

This verifies the SCD2 SQL classifications and transaction rollback against the deployed dimension schema. It does not prove that the daily customer source and staging path carries region, segment, or consent, or that the point-in-time and current-region marts return the required result. Those remain open for scenario 7.
