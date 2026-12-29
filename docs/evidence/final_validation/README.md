# Final Data Validation

## Validated results

| Metric | Result |
|---|---:|
| Total orders | 1,000,000 |
| Unique orders | 1,000,000 |
| Total items | 1,000,000 |
| Current customers | 200,000 |
| Current products | 5,000 |
| Customer tokens | 200,000 |
| Missing order FX coverage | 0 |
| Missing item USD amounts | 0 |
| Marketing audience | 159,803 |
| Reconciliation exceptions | 10,485 |
| Reconciliation match rate | 98.9515% |

## Reconciliation explanation

All 10,485 remaining amount mismatches have:

- Item source version: 2
- Order source version: 1

The newer item records were preserved during historical backfill.
Discrepancies are reported instead of silently overwriting corrected data.

## Security

- HMAC-SHA256 customer tokenization.
- Secret Manager key version 1.
- Restricted customer token mapping.
- Marketing view excludes raw customer identifiers.
- Current marketing consent is applied.

Automated token refresh and analyst IAM restrictions remain pending.

## Historical backfill

- 60 historical source dates.
- 1 million orders.
- 1 million generated order items.
- Direct BigQuery backfill used as a time-saving alternative to 60 Spark jobs.
- Version-aware MERGE preserved newer corrections.

Note: Customer region, segment and consent were synthetically assigned
for assessment demonstration because they were absent from the source.
