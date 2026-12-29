# Assessment status

The candidate brief is the source of truth. Detailed requirement-by-requirement findings are in [Assessment gap review](ASSESSMENT_GAP_REVIEW.md). This status reflects checked-in artifacts and the live inventory available so far; code support alone is not a passed scenario.

## Verified core work

- User-confirmed Airflow DAG testing.
- Checked-in daily pipeline, customer pipeline, BigQuery reconciliation, and downstream replay evidence.
- GCP project contains the source, status, and PII services; extractor and file-generator jobs; data buckets; and staging, curated, marts, operations, and restricted datasets.
- A Cloud Monitoring dashboard, three enabled alert policies, and three log-based metrics are deployed. The policies use Dataproc signals and have not been exercised as incidents.
- README, runbook, and data contracts are present. Recent monitoring and operations documentation commits are pushed to GitHub.

## Required scenarios

| # | Brief scenario | Status |
|---:|---|---|
| 1 | Extractor interruption after page 50, then replay | Not demonstrated |
| 2 | One-hour API chaos: 30% 429 and 10% 5xx | Partial; retry code exists, scenario not run |
| 3 | Parallel 14-day backfill | Not demonstrated |
| 4 | Refund an order from 20 days ago and correct all downstream views/status | Partial; labeled extraction exists, downstream proof missing |
| 5 | Five-hour late file plus D-4 correction and provisional/final handling | Partial; generator/replay support exists, scenario not run |
| 6 | Unknown customer/product inferred members and later resolution | Not demonstrated |
| 7 | Mid-month customer region change and both regional reports | Partial; corrected SCD2 fixture passed in rollback mode, but the deployed source/staging/merge path does not carry region, segment, or consent |
| 8 | 0.05% malformed rows continue; 5% fails without publishing and alerts | Partial; quarantine/fault-injection code exists, thresholds not run |
| 9 | Additive and breaking schema changes | Partial; generator and header checks exist, no run evidence |
| 10 | Concurrent same-date runs serialize without corruption | Partial; DAG concurrency limit exists, no concurrent run evidence |
| 11 | Analyst denied, support lookup allowed, access audited | Partial; service exists, persona and audit proof missing |
| 12 | Customer deletion across every layer with evidence and replay protection | Not demonstrated |

## Submission gaps

- No analysis document found in the repo inventory.
- No measured GCP spend is recorded.
- Empty-project deployment under 20 minutes is not demonstrated; Terraform does not manage all deployed resources.
- Budget configuration and alert notification to a real channel are not verified.
- Source contracts are Markdown only; YAML contracts and enforcement are not evidenced.

Do not mark a scenario passed until its run evidence and downstream checks are captured. Avoid running destructive customer-data scenarios against the assessment tables; use an isolated test dataset or unique synthetic fixtures.
