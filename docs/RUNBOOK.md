# Operations runbook

This runbook describes the recovery steps supported by the current repository. Confirm the active GCP project before running any command:

```powershell
gcloud config get-value project
```

It should be `ecommerce-de-assessment`. Keep credentials out of shell history and source control. Do not delete or recreate buckets as a recovery step.

## Monitoring

The dashboard and three enabled policies are deployed from `terraform/monitoring.tf`. They read Dataproc batch logs. Freshness means no successful Spark transformation was observed for 23 hours 30 minutes; it does not guarantee downstream BigQuery tasks completed. The pipeline-failure policy counts Dataproc error logs. The data-quality policy watches the Spark reconciliation failure marker. No notification channel is configured, so incidents appear in Cloud Monitoring. Verify the batch and partition status before replaying.

## Check a run

1. In Airflow, open the relevant DAG (`ecommerce_hourly`, `ecommerce_daily`, or `ecommerce_weekly`) and inspect the run for the logical date.
2. Find the first failed task and read its task log before retrying.
3. For file-based runs, confirm the GCS batch has a manifest and `_SUCCESS` marker. A batch without both is incomplete and should not be treated as ready.
4. Check the corresponding row in `ecommerce_dev_operations.partition_status` and compare its status, refresh time, row count, and run ID with the Airflow run.
5. Check the staging and curated tables for the same batch or logical date before triggering work again.

## Rerun a date or backfill

Use the existing DAG's manual-run controls and set the logical date to the date being repaired. Keep the run in the same environment and use the existing DAG task graph. For a multi-day backfill, run a bounded date range and monitor BigQuery and Dataproc usage; do not launch a large backfill merely to test the setup.

The DAGs and their run parameters are the source of truth. If the Airflow deployment does not expose a logical-date override, use the deployment's documented Airflow CLI/API instead of editing the DAG or changing the system clock.

## Replay an existing batch

The downstream replay evidence covers staging load, curated merge, mart refresh, quality checks, and status publication. Before replaying, record the batch ID and current row counts/checksums. Replay the same batch through the existing DAG path, then confirm the counts and checksums are unchanged. Do not regenerate source files if the goal is only to verify downstream idempotency.

## Late or corrected files

- Check the manifest, source date, file checksums, and completion marker.
- Keep the original batch for audit and identify the corrected file as a new source version or batch according to the generator contract.
- Reprocess the affected logical date.
- Confirm the version-aware merge retained the newest source record and that curated counts reconcile.
- Record unresolved source-versus-curated differences; do not overwrite them manually to make reconciliation pass.

## Quarantine and data quality

Inspect the Spark quarantine output for the failing dataset and batch. Keep the original input, identify the failed validation rule, and correct the source or transformation before replaying. Do not copy quarantined rows directly into curated tables. The current daily DAG fails its quality task when the configured SQL assertions fail; investigate the first failing query in `sql/tests/` or `sql/marts/`.

## Customer PII and deletion requests

Use the PII lookup service and restricted BigQuery tables only through the intended service identity. Confirm caller authorization and preserve the audit record. Before processing a deletion request, identify the customer token and all affected raw, processed, staging, curated, and restricted records. The repository evidence does not yet prove permanent deletion across every layer, so do not report a request as fully completed until each layer and replay protection have been checked.

## Token and secret changes

The tokenization secret is held in Secret Manager. Rotate it through the approved secret process, update the consuming service configuration, and verify that new lookups work before retiring the old version. Do not print secret values or place them in environment files committed to Git.

## Teardown

Do not run Terraform destroy against the live assessment project. Buckets and datasets contain assessment data, and the current Terraform state is not shown to cover every deployed resource. For a disposable environment, review the exact Terraform plan and confirm the target project and data-retention requirements before teardown.
