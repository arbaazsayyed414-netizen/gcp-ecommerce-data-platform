# Assessment gap review

This review uses the candidate brief as the requirement source and distinguishes checked-in evidence from code capability and live execution evidence. It does not mark a scenario complete from implementation alone.

## Scenario review

| # | Required scenario | Evidence currently available | Status |
|---:|---|---|---|
| 1 | Kill extraction after page 50 of 75, then rerun with no gaps or duplicates | Downstream batch replay evidence exists. No captured source interruption at page 50 or clean source rerun comparison. | Not demonstrated |
| 2 | Run one hour at 30% 429 and 10% 5xx; bounded retry or clean alerting; respect rate limit | Extractor has retry logic and the mock API can return 503. No configurable 429/5xx rates or one-hour run evidence. | Partial |
| 3 | Parallel 14-day backfill with same result, rate limit respected, no overlapping writes | Historical data and a few individual generator dates exist. No 14-day parallel run or comparison evidence. | Not demonstrated |
| 4 | Update a 20-day-old order to refunded and correct facts, marts, and status | A successful extractor execution is labeled as an old-order correction. No captured end-to-end downstream verification for that scenario. | Partial |
| 5 | Deliver an item file five hours late and a D-4 correction; publish provisional then final and rebuild D-4 | Generator supports a correction lookback; ordinary file bundles and replay evidence exist. No late-arrival/finality scenario evidence. | Partial |
| 6 | Unknown customer and product create inferred members, later resolved by snapshots | Dimension SQL and Spark processing exist. No captured scenario run and before/after evidence found. | Not demonstrated |
| 7 | Change customer region mid-month; point-in-time and current-region reporting both correct | The SCD2 test was aligned to the live dimension and executed with `apply_changes=false`. It classified one change, insert, metadata-only, replay, and stale row, then rolled back. The daily source/staging/merge path still does not carry region, segment, and consent, and the two regional reports were not verified. | Partial |
| 8 | 0.05% malformed rows quarantine and continue; 5% fails without publishing and alerts | Spark quarantine logic and generator fault injection exist. No two-threshold run evidence or alert evidence. | Partial |
| 9 | Additive schema change flows; breaking change is blocked with a precise alert | Generator options and Spark header checks exist. No captured run evidence; alert behavior is unverified. | Partial |
| 10 | Trigger two same-date runs concurrently; only one writes | DAG configuration limits active daily runs. No concurrent-trigger evidence. | Partial |
| 11 | Analyst denied vault access, support lookup succeeds, audit record exists | PII lookup service and restricted dataset exist. Persona IAM denial/success and audit evidence are not captured. | Partial |
| 12 | Delete one customer's data or make it unlinkable in every layer and produce evidence | Repository describes deletion as partial. No end-to-end deletion run, layer-by-layer check, or replay-protection evidence. | Not demonstrated |

## Submission requirements

- **Repository and commit history:** Public GitHub repository exists; the recent monitoring and operations commits are pushed.
- **README:** Architecture diagram, table catalogue, design decisions, assumptions/limitations, and 100x discussion are present. The empty-project deployment is not one-command and Terraform does not yet manage all deployed resources.
- **Runbook and contracts:** Markdown runbook and data contract are present. YAML contracts and proof that the pipeline enforces all contract fields/rules are not present.
- **Actual spend:** Not recorded; must come from billing data.
- **Budget:** Budget and notification setup are not confirmed in repo or evidence.
- **Live readiness:** User confirmed DAGs work in Airflow. Clean-project redeployment in under 20 minutes is not demonstrated.
- **Analysis document:** No analysis document is present in the repository inventory.

## Verified core evidence

Checked-in evidence records a successful daily pipeline, downstream replay with unchanged row counts/checksums, 200,000-customer processing and replay, and BigQuery reconciliations. GCP inventory showed source/status/PII Cloud Run services, extractor/file-generator jobs, data buckets and BigQuery datasets. A Monitoring dashboard and three enabled policies were deployed; policies use Dataproc signals and have not been exercised as incidents.

## Safe next steps

1. Keep the live project and customer rows unchanged while fixing and running isolated scenarios.
2. Carry region, segment, and consent through the customer source/staging/merge path and verify both regional reports in an isolated dataset; the fixture now matches the live dimension schema and has passed a rollback run.
3. Added six isolated extractor tests for Retry-After, bounded backoff, 503 retry/exhaustion, and response-shape validation. They pass; pagination, window, idempotency, and local Spark unit coverage remain.
4. Capture each scenario's run ID, inputs, outputs, and verification query before changing its status to passed.
5. Finish the submission gaps: analysis document, YAML source contracts, deployment/state plan, budget/spend evidence, and alert-channel evidence.

