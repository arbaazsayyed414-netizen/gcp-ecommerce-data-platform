# E-commerce data platform on Google Cloud

This repository contains a synthetic e-commerce pipeline built for the Data Engineer L3 assessment. Orders arrive through an API; order items, customer, product, and FX records arrive as files. Airflow coordinates ingestion, Spark transformations, and BigQuery loads.

## Architecture

```mermaid
flowchart LR
  A[Orders API<br/>Cloud Run] --> B[API extractor<br/>Cloud Run Job]
  C[File generator<br/>Cloud Run Job] --> D[GCS raw]
  B --> D
  D --> E[Airflow DAGs]
  E --> F[Dataproc Serverless<br/>PySpark]
  F --> G[GCS processed]
  G --> H[BigQuery staging]
  H --> I[Curated facts and dimensions]
  I --> J[BigQuery marts]
  I --> K[Status API]
  I --> L[PII lookup API]
```

The pipeline uses immutable manifests and completion markers for file batches. Spark writes valid and quarantined records separately. BigQuery loads are keyed by batch and use version-aware `MERGE` statements so a replay does not create duplicate facts or replace newer source versions with older ones.

## Repository map

- `terraform/` — current Terraform for raw and processed buckets, five datasets, and the API extractor job.
- `src/` — source API, file generator, extractor, Spark jobs, and status and PII APIs.
- `dags/` — hourly, daily, weekly, and customer-validation Airflow DAGs.
- `sql/` — staging, curated, dimensions, marts, governance, and validation SQL.
- `tests/` — extractor and generated-data checks.
- `docs/evidence/` and `evidence/` — captured run and reconciliation evidence.

## Current project inventory

The deployed assessment project is `ecommerce-de-assessment` in `us-central1`. A read-only inventory found two GCS data buckets, five BigQuery datasets, three Cloud Run services (`ecommerce-source-api`, `ecommerce-status-api`, and `ecommerce-pii-api`), and two Cloud Run jobs (`ecommerce-api-extractor` and `ecommerce-file-generator`).

The Terraform currently in this repository does not yet manage all of those deployed resources. Do not apply it to the existing project until its state has been reconciled with the deployed resources. The safe starting point is to review a plan and import existing resources where appropriate; otherwise Terraform may report name conflicts or attempt to create duplicates.

## BigQuery catalogue

| Dataset / table | Grain | Partitioning | Clustering | Load pattern |
|---|---|---|---|---|
| `ecommerce_dev_staging` silver tables | One source record per batch | Logical or source date, table-dependent | Batch and business key | Batch-scoped append/load, then validated |
| `ecommerce_dev_curated.fact_order_items` | One order item | `first_seen_date` | Order, item, product | Idempotent batch `MERGE` |
| `ecommerce_dev_curated.fact_orders` | One order | `order_date` | Order, customer, product | Version-aware incremental `MERGE` |
| `ecommerce_dev_curated.dim_customers` | One customer version | `DATE(effective_from)` | Customer | SCD Type 2 `MERGE` |
| `ecommerce_dev_curated.dim_products` | One product version | `DATE(effective_from)` | Product | SCD Type 2 `MERGE` |
| `ecommerce_dev_curated.fx_rates` | One currency and rate date | `rate_date` | Currency | Incremental `MERGE` |
| `ecommerce_dev_operations.partition_status` | One dataset and logical date | `partition_date` | Dataset | Upserted after pipeline processing |
| `ecommerce_dev_restricted` PII tables | Token mapping or audit event | Audit table: request date | Customer token or caller | Restricted service access |

See the table DDL and merge logic under `sql/` for the authoritative columns and keys. The marts are built from curated data; their exact grain and refresh SQL are in `sql/marts/`.

## Run locally or deploy

Prerequisites include the Google Cloud CLI, Terraform, Python, and access to the assessment project. Use synthetic data only. Never put a service account key or other credential in this repository.

```powershell
gcloud auth login
gcloud config set project ecommerce-de-assessment
```

Terraform requires an explicit project ID:

```powershell
cd terraform
terraform init
terraform plan -var="project_id=ecommerce-de-assessment" -var="region=us-central1"
```

Review the plan before applying. The existing project has resources that are not all represented in the checked-in Terraform, so the command above is a planning step, not a safe instruction to apply against the live project. A clean-project deployment still needs Terraform for the remaining services and jobs, IAM, secrets, scheduling, budget, and state setup. The monitoring dashboard and alert policies are now defined and deployed.

The DAGs expect their Google Cloud libraries and credentials to be available in the Airflow environment. Run them in the configured Airflow environment; do not assume a local Airflow install is equivalent to the deployed setup.

## Design choices

- GCS keeps raw input separate from processed output so source payloads can be inspected and reprocessed.
- A manifest and `_SUCCESS` marker distinguish a complete source batch from a partial upload.
- Spark applies schema and record checks and writes rejected rows to quarantine.
- BigQuery facts are partitioned by business date and clustered by common lookup keys.
- Customer and product dimensions keep effective dates for history.
- PII mapping is isolated in the restricted dataset and accessed through a separate lookup API.
- Batch IDs and source versions support replay and correction handling.

## Evidence and remaining work

Evidence in this repository includes a successful daily run, a downstream replay with unchanged row counts and checksums, a 200,000-row customer pipeline run, and BigQuery reconciliation results. The evidence notes also identify uncompleted scenarios; see [assessment status](docs/ASSESSMENT_STATUS.md).

A Cloud Monitoring dashboard and three enabled alert policies are deployed from `terraform/monitoring.tf`. They use Dataproc batch logs: Spark completion for freshness, Dataproc errors for pipeline failures, and the Spark reconciliation marker for data-quality failures. They do not prove that downstream BigQuery and Airflow tasks completed. No notification channel is configured, so incidents are visible in Monitoring. Alert-trigger evidence, complete Terraform coverage, several failure and deletion scenarios, and final spend reporting remain open.

## Cost and scale

Actual GCP spend must be read from the project's billing reports for the assessment period; it is not recorded in the checked-in evidence yet. Add the measured amount here before submission. Dataproc Serverless and Cloud Run reduce always-on compute, but storage, BigQuery scans, job startup, and logs still incur usage.

At 100× volume, keep the same batch contract and idempotent keys, increase Spark parallelism and partition sizing, control BigQuery scan costs with date filters and clustering, and move high-volume orchestration to a managed Airflow deployment with explicit concurrency limits. Revisit hot partitions and API rate limits before increasing parallel extraction.

## Operations

See [the runbook](docs/RUNBOOK.md) for reruns, backfills, late files, quarantine, PII requests, and teardown considerations. See [data contracts](docs/DATA_CONTRACTS.md) for source expectations.
