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

A read-only inventory found the source, status, and PII Cloud Run services; API extractor and file generator Cloud Run jobs; two data buckets; and the staging, curated, marts, operations, and restricted BigQuery datasets.

## Remaining before submission

- Apply the monitoring Terraform after reconciling state, confirm Airflow task logs reach Cloud Logging, and verify the freshness, pipeline-failure, and data-quality alerts with captured evidence.
- Bring the deployed services, jobs, IAM, secrets, scheduling, budget, and monitoring into Terraform without creating duplicates.
- Run and capture the assessment's remaining failure, correction, schema-evolution, concurrency, access, and deletion scenarios.
- Verify deletion through raw, processed, staging, curated, and restricted storage, including replay protection.
- Record actual GCP spend from billing reports.
- Confirm a clean-project deployment path and live-project redeployment time.

Do not mark an item complete based only on a configuration file or a proposed command. Add the run output or other direct evidence when the behavior has been exercised.

