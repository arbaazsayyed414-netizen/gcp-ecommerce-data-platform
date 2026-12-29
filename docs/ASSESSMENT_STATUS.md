# Assessment status

This file separates captured evidence from work that still needs a live check. It is based on the repository and a read-only inventory of `ecommerce-de-assessment`.

## Verified in repository evidence

- Daily pipeline run with successful task statuses and staging/curated reconciliation.
- Downstream replay with unchanged row counts and checksums.
- Customer pipeline processed 200,000 rows and its replay kept the same fingerprint.
- Final BigQuery validation reports 1,000,000 orders and 1,000,000 order items, with no missing FX coverage for orders and no missing USD item amounts.
- The repository includes SQL scenario tests for customer SCD Type 2 behavior.

These are statements about checked-in evidence; they are not a claim that every assessment scenario has passed.

## Observed in the live project

A read-only inventory found the source, status, and PII Cloud Run services; API extractor and file generator Cloud Run jobs; two data buckets; and the staging, curated, marts, operations, and restricted BigQuery datasets. Terraform has since deployed one dashboard and three enabled alert policies, plus three log-based metrics. The policies use Dataproc batch logs and have not yet been exercised as incidents.

## Scenario evidence matrix

| # | Assessment scenario | Current evidence | Status |
|---:|---|---|---|
| 1 | API interruption and replay | Downstream batch replay is captured; an API interruption and source replay are not | Pending |
| 2 | API 429 and 5xx responses | The source API supports failure behavior; no recovery run evidence is checked in | Pending |
| 3 | 14-day backfill | Historical data was loaded, but the required bounded backfill run is not evidenced | Partial |
| 4 | Historical order correction | Version-aware merge and reconciliation evidence exists; the scenario-specific run is not | Partial |
| 5 | Late and corrected files | Manifest and replay handling exist; a late/correction run is not captured | Partial |
| 6 | Unknown dimension records | No scenario evidence found | Pending |
| 7 | Customer region change | SCD Type 2 SQL scenario exists; full pipeline evidence is not captured | Partial |
| 8 | Malformed records and quarantine | Quarantine paths exist; no malformed-record run evidence is checked in | Pending |
| 9 | Schema evolution | No scenario evidence found | Pending |
| 10 | Concurrent pipeline runs | No scenario evidence found | Pending |
| 11 | PII access and audit | Tokenization and lookup service exist; access-control and audit verification is incomplete | Partial |
| 12 | Customer deletion | Deletion logic is partial; permanent end-to-end deletion and replay protection are unverified | Partial |

## Remaining before submission

- Trigger and capture evidence for the deployed freshness, pipeline-failure, and data-quality alerts. The current policies use Dataproc logs; they do not detect every downstream Airflow or BigQuery failure. Add a notification channel if reviewer notification is required.
- Bring the deployed application services and remaining jobs, IAM, secrets, scheduling, budget, and Terraform state setup under the same deployable configuration without creating duplicates.
- Run and capture the assessment's remaining failure, correction, schema-evolution, concurrency, access, and deletion scenarios.
- Verify deletion through raw, processed, staging, curated, and restricted storage, including replay protection.
- Record actual GCP spend from billing reports.
- Confirm a clean-project deployment path and live-project redeployment time.

Do not mark an item complete based only on a configuration file or a proposed command. Add the run output or other direct evidence when the behavior has been exercised.
