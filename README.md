# Kloud Kart History and Promotions

A PySpark batch pipeline that processes two years of Kloud Kart's shopper activity and orders, applies Finance corrections and publishes curated Apache Iceberg tables for promotion reporting.

The historical reporting period covers 1 October 2024 to 30 September 2026.

The pipeline accounts for 113,236,843 source records and calculates performance for 74 promotions.

## Prerequisites

- Docker Desktop with Docker Compose
- PowerShell
- Internet access during initial setup
- Sufficient memory and disk space for the generated history and Iceberg warehouse

Run all commands from the project root.

The supplied environment assigns four CPUs and 6 GiB of memory to Spark and two CPUs and 2 GiB of memory to the Pandas baseline.

Keep these limits unchanged when reproducing measurements.

## Choose an execution path

| Purpose | Procedure |
|---|---|
| Build a new historical environment | Complete Steps 1–5 |
| Inspect an existing historical environment | Complete Step 2, then Step 7 |
| Rehearse a rebuild without replacing live tables | Follow the trial instructions in Step 4 |
| Reprocess a business month | Follow Step 6 |
| Prepare a new Module 5B handover | Follow Step 8 |
| Verify Finance corrections through time travel | Follow Step 9 |
| Demonstrate schema and partition evolution | Follow Step 10 |
| Inspect maintenance operations | Follow Step 11 |

**Existing Module 5B baseline:** Preserve the historical warehouse, generated exports and protected references. Use the trial warehouse for additional rebuild measurements.

Review the [Module 5B handover](work/docs/module_5b_handover.md) before changing a shared historical environment.

## 1. Configure the environment

Create the local environment file if it does not already exist.

```powershell
if (-not (Test-Path ".env")) {
    Copy-Item ".env.example" ".env"
}
```

Open `.env`, set `COHORT=cohort_1` and provide your own `JUPYTER_TOKEN`.

Keep credentials in the local environment file and outside version control.

Validate the Compose configuration.

```powershell
docker compose config --quiet

if ($LASTEXITCODE -ne 0) {
    throw 'Invalid Docker Compose configuration'
}
```

## 2. Start the services

```powershell
docker compose --profile history up -d

docker compose --profile history ps
```

The default service addresses are:

| Service | Address |
|---|---|
| JupyterLab | http://localhost:8888 |
| Spark History Server | http://localhost:18080 |

Set the container paths used in the following commands.

```powershell
$work = '/home/jovyan/work'
$jobs = "$work/jobs"
$diagnostics = "$work/diagnostics"
$runner = "$jobs/run_pipeline.py"
```

Repeat these variable assignments when opening a new PowerShell session.

## 3. Generate the historical data

Skip this step if the historical exports already exist.

```powershell
docker compose exec spark bash -c `
    'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/history'

if ($LASTEXITCODE -ne 0) {
    throw 'Historical data generation failed'
}
```

The generator produces shopper activity, order exports, products, promotions and Finance corrections.

Preserve the generated exports in their original locations.

## 4. Build the curated tables

### New historical environment

Run the following command when creating the historical warehouse.

```powershell
docker compose run --rm spark python `
    $runner full --live

if ($LASTEXITCODE -ne 0) {
    throw 'Historical rebuild failed'
}
```

The full rebuild:

1. Reads the supplied exports using explicit schemas.
2. Validates source records and identifies repeated deliveries.
3. Preserves original order-line versions.
4. Selects the latest order-line versions.
5. Applies valid Finance corrections once.
6. Calculates promotion performance against comparable ordinary periods.
7. Reconciles source and output populations.
8. Publishes and verifies the nine curated tables.

The `--live` option selects the historical warehouse. Running this command against an existing warehouse replaces its current table contents.

### Isolated trial rebuild

Use the following command to rehearse the rebuild without replacing the live historical tables.

```powershell
docker compose run --rm spark python `
    $runner full --label trial

if ($LASTEXITCODE -ne 0) {
    throw 'Trial rebuild failed'
}
```

| Environment | Warehouse |
|---|---|
| Historical | `/home/jovyan/lake/warehouse` |
| Trial | `/home/jovyan/lake/05a-trial/warehouse` |

The runner uses the trial warehouse when `--live` is omitted.

Record the terminal `ELAPSED` and `RESULT` values. A successful application can still exceed its runtime target.

## 5. Verify promotion performance

Independently recalculate the promotion results and compare them with the published historical table.

```powershell
docker compose run --rm spark python `
    $runner verify --live

if ($LASTEXITCODE -ne 0) {
    throw 'Promotion verification failed'
}
```

The historical verification evaluated 6,147 comparable periods and matched all 74 published promotion results with zero differences.

The [promotion methodology](work/docs/promotion_methodology_comparison.md) explains the comparison periods, business timestamps, order versions, cancellation rules and differences from the original analyst report.

## 6. Reprocess a single business month

Monthly replacement supports business months from `2024-10` to `2026-09`.

The following example uses the isolated trial warehouse. Complete a trial rebuild before running these commands.

### Prepare the source manifest

```powershell
docker compose run --rm spark python `
    $runner manifest

if ($LASTEXITCODE -ne 0) {
    throw 'Source manifest preparation failed'
}
```

The manifest identifies source files that may contain records belonging to the selected business month.

### Preview the replacement

```powershell
$month = '2025-03'

docker compose run --rm spark python `
    $runner month $month

if ($LASTEXITCODE -ne 0) {
    throw "Preview failed for $month"
}
```

Review the selected files, reconciliation results and proposed changes before applying the replacement.

### Apply the replacement

```powershell
docker compose run --rm spark python `
    $runner month $month --apply

if ($LASTEXITCODE -ne 0) {
    throw "Monthly replacement failed for $month"
}
```

The replacement uses the business month derived from the underlying records.

The job checks the affected datasets and verifies the published results.

For an authorised historical replacement, use `--live` consistently when preparing the manifest, previewing and applying the month.

Review the [recovery runbook](work/docs/runbooks/recovery.md) before changing the historical warehouse.

### Verify historical monthly equivalence

The historical diagnostic requires an earlier verification captured before the monthly replacements, the matching protected baseline and retained Iceberg snapshots.

```powershell
$before = Read-Host 'Pre-replacement verification filename'

docker compose exec spark spark-submit `
    "$diagnostics/verify_monthly_equivalence.py" `
    --before $before

if ($LASTEXITCODE -ne 0) {
    throw 'Historical monthly equivalence verification failed'
}
```

Supply the filename without its directory.

The historical validation covered March 2025, August 2026 and November 2024.

All 18 comparisons passed with zero missing or additional business records.

## 7. Inspect the results

Run the following queries through a Spark SQL session configured with the supplied Iceberg catalog.

### List the curated tables

```sql
SHOW TABLES IN lake.curated;
```

### Review promotion performance

```sql
SELECT *
FROM lake.curated.fact_promotion_performance
ORDER BY promo_code;
```

### Review Finance outcomes

```sql
SELECT
    application_status,
    COUNT(*) AS instructions
FROM lake.curated.finance_correction_audit
GROUP BY application_status
ORDER BY application_status;
```

### Review corrected order lines

```sql
SELECT
    order_id,
    line_no,
    discount_ghs,
    net_revenue_ghs,
    finance_reason
FROM lake.curated.fact_order_line_corrected
WHERE finance_corrected = TRUE
ORDER BY order_id, line_no
LIMIT 20;
```

### Review source reconciliation

```sql
SELECT *
FROM lake.curated.source_reconciliation_counts;
```

### Expected historical records

The verified `cohort_1` historical build produced the following results.

| Table | Records |
|---|---:|
| `fact_clickstream_event` | 107,493,310 |
| `fact_order_line_original` | 5,310,290 |
| `fact_order_line_corrected` | 5,089,479 |
| `finance_correction_audit` | 1,891 |
| `dim_product` | 1,200 |
| `dim_promotion` | 74 |
| `source_reconciliation_counts` | 55 |
| `source_exceptions` | 430,078 |
| `fact_promotion_performance` | 74 |

The nine tables contain overlapping populations. Their individual row counts serve different reporting and verification purposes.

### Promotion decision scorecard

Open the [promotion decision scorecard](work/docs/promotion_scorecard.html) locally in a web browser.

```powershell
Start-Process .\work\docs\promotion_scorecard.html
```

The scorecard supports promotion searches, category filtering, rankings by sales increase and comparison against ordinary trading periods.

It works offline.

## 8. Prepare a new Module 5B handover

Skip this section if the protected baseline already exists.

The Iceberg warehouse and local baseline belong to the environment where the history was built. A fresh checkout requires its own verified historical build before preparing a new baseline.

Complete all intended historical replacements before protecting the handover.

Stop competing writers and run the following commands separately. Continue only after each preceding check succeeds.

### Verify the historical tables

```powershell
docker compose run --rm spark spark-submit `
    "$diagnostics/verify_historical_tables.py"

if ($LASTEXITCODE -ne 0) {
    throw 'Historical table verification failed'
}
```

### Reconcile the handover

Enter the successful verification filename printed by the preceding command, without its directory.

```powershell
$verification = Read-Host 'Historical verification filename'

docker compose run --rm spark spark-submit `
    "$jobs/08_reconcile_handover.py" `
    --verification $verification

if ($LASTEXITCODE -ne 0) {
    throw 'Handover reconciliation failed'
}
```

Review the source totals, financial figures, category relationships and snapshot stability before accepting the handover.

### Prepare the baseline

```powershell
$reconciliation = Read-Host 'Handover reconciliation filename'

docker compose run --rm spark python `
    "$jobs/09_prepare_5b_baseline.py" `
    --reconciliation $reconciliation

if ($LASTEXITCODE -ne 0) {
    throw 'Baseline preparation failed'
}
```

Job 09 creates the local `module_5b_baseline.json` after validating the handover reconciliation.

### Preview the historical tags

```powershell
docker compose run --rm spark spark-submit `
    "$jobs/10_protect_5b_baseline.py"

if ($LASTEXITCODE -ne 0) {
    throw 'Historical tag preview failed'
}
```

Review the nine target snapshots against the accepted handover.

### Protect the accepted snapshots

After confirming the preview, create the missing historical tags.

```powershell
docker compose run --rm spark spark-submit `
    "$jobs/10_protect_5b_baseline.py" `
    --apply

if ($LASTEXITCODE -ne 0) {
    throw 'Historical snapshot protection failed'
}
```

The expected confirmation is:

```text
TAGS_VERIFIED=9 MAIN_SNAPSHOTS_UNCHANGED=TRUE
```

Keep the local baseline and its corresponding Iceberg warehouse together. Never copy snapshot identifiers between independently generated warehouses.

## 9. Verify Finance corrections through time travel

Job 19 compares the protected original and corrected order-line versions and recalculates the financial effect of Finance's instructions.

The comparison requires:

- The existing historical Iceberg warehouse.
- The matching local `module_5b_baseline.json`.
- The protected `module_5b_baseline` tags.
- The historical snapshots referenced by the baseline.

Run the following command after completing the historical handover.

```powershell
docker compose exec spark spark-submit `
    "$jobs/19_finance_time_travel.py"

if ($LASTEXITCODE -ne 0) {
    throw 'Finance time-travel verification failed'
}
```

Job 19 reads protected Iceberg snapshots using `versionAsOf`.

It compares four tables:

- `fact_order_line_original`
- `fact_order_line_corrected`
- `finance_correction_audit`
- `fact_promotion_performance`

The verification selects the latest original order-line versions, matches the corrected records and checks the applied discounts and correction reasons.

It recalculates promotion sales using the same business timestamps, categories, promotion windows and cancellation rules.

### Verified Finance reconciliation

| Outcome | Records |
|---|---:|
| Instructions received | 1,891 |
| Applied | 1,884 |
| Duplicate | 2 |
| Unmatched | 5 |
| Current order lines compared | 5,089,479 |
| Non-cancelled order lines | 4,817,137 |
| Promotions verified | 74 |
| Promotions with changed sales | 1 |
| Corrected lines contributing to FS2603A | 1,768 |

### Verified financial comparison

| Measure | Before (GHS) | After (GHS) | Change (GHS) |
|---|---:|---:|---:|
| All corrected lines | 1,390,310.15 | 1,042,727.64 | −347,582.51 |
| Non-cancelled historical sales | 6,008,362,151.75 | 6,008,025,112.19 | −337,039.56 |
| Promotion FS2603A | 2,731,858.69 | 2,394,819.13 | −337,039.56 |

Finance's corrections reduced reported sales for FS2603A by 12.34%.

The difference between the adjustment across all corrected lines and the reported sales adjustment arises from excluding cancelled lines.

The completed historical comparison returned:

```text
APPLIED_REASON_AND_DISCOUNT_MATCH=PASS
MATCHED_CURRENT_LINES= 5089479
PROMOTIONS_VERIFIED= 74 CHANGED= 1
TAGS_AND_MAIN_STABLE=PASS STATUS=SUCCESS
```

Job 19 performs a read-only comparison. The historical tags and current snapshots checked during execution remained unchanged.

## 10. Demonstrate Iceberg table evolution

Job 13 supports three execution modes.

| Mode | Purpose |
|---|---|
| `--inspect` | Inspect existing historical schemas, partitions and Finance coverage |
| `--experiment` | Demonstrate schema and partition evolution |
| `--finance-evolution` | Demonstrate adding and populating Finance correction reasons |

The experiments use separate Iceberg tables populated from protected historical data.

### Inspect existing historical tables

```powershell
docker compose exec spark spark-submit `
    "$jobs/13_evolve_curated_tables.py" `
    --inspect

if ($LASTEXITCODE -ne 0) {
    throw 'Historical Iceberg inspection failed'
}
```

This checks the historical schemas, partition specifications, Finance correction coverage and protected references.

### Demonstrate partition evolution

```powershell
docker compose exec spark spark-submit `
    "$jobs/13_evolve_curated_tables.py" `
    --experiment

if ($LASTEXITCODE -ne 0) {
    throw 'Partition evolution experiment failed'
}
```

The experiment adds a column and category partition field to an existing experimental table containing July to September 2026 shopper activity.

It evaluates the original monthly layout, metadata-only evolution and physical reorganisation.

The completed experiment produced the following results.

| Verification | Result |
|---|---|
| Initial records | 16,351,581 |
| Final records | 16,351,581 |
| Initial active files | 3 |
| Final active files | 15 |
| Mixed partition specifications | Passed |
| Monthly isolation | Passed |
| Removal of absent categories | Passed |
| Empty-month replacement | Passed |
| Historical snapshot accessibility | Passed |
| Final row comparison | Passed |

The historical curated tables retain their business-month partitioning.

### Demonstrate Finance schema evolution

```powershell
docker compose exec spark spark-submit `
    "$jobs/13_evolve_curated_tables.py" `
    --finance-evolution

if ($LASTEXITCODE -ne 0) {
    throw 'Finance schema evolution failed'
}
```

The historical corrected order table already contains Finance reasons.

This experiment reproduces the changed requirement using an isolated copy of all corrected order lines without the `finance_reason` column.

It adds the column to the existing experimental table and uses `MERGE INTO` to populate the applicable reasons without recalculating discounts.

The completed experiment produced the following results.

| Measurement | Result |
|---|---:|
| Order lines | 5,089,479 |
| Corrected lines | 1,884 |
| Initial active files | 24 |
| Schema addition | 0.077 seconds |
| Data files changed during schema addition | 0 |
| Reason backfill | 2.924 seconds |
| Existing files retained | 23 |
| Files replaced | 1 |
| Missing, blank or unexpected reasons | 0 |
| Financial change | GHS 0.00 |

Adding the column preserved the existing data snapshot. The subsequent merge replaced one file and retained the remaining 23.

All resulting rows matched the protected corrected order table.

Both evolution experiments verified the following historical protection checks.

```text
TAGS_VERIFIED=9
LIVE_SNAPSHOTS_STABLE=TRUE
LIVE_METADATA_STABLE=TRUE
```

The experiments preserved the historical tables required by Module 5B.

## 11. Inspect Iceberg maintenance

### Preview historical maintenance

```powershell
docker compose exec spark spark-submit `
    "$jobs/11_maintain_iceberg.py"

if ($LASTEXITCODE -ne 0) {
    throw 'Maintenance preview failed'
}
```

The default maintenance operation produces a preview.

Review the affected tables, snapshot references and candidate files before applying maintenance.

Follow the [recovery runbook](work/docs/runbooks/recovery.md) when handling an interrupted publication or abandoned files.

### Demonstrate maintenance in isolation

```powershell
docker compose exec spark spark-submit `
    "$jobs/17_demonstrate_maintenance.py"

if ($LASTEXITCODE -ne 0) {
    throw 'Maintenance demonstration failed'
}
```

This demonstration uses a disposable experimental table to examine snapshot expiry and orphan cleanup.

### Review measured layout improvements

| Measurement | Before | After |
|---|---:|---:|
| Promotion report files | 63 | 1 |
| Median promotion query | 0.431s | 0.106s |
| Median promotion query input | 420,168 bytes | 6,460 bytes |
| Experimental compression storage | 362.772 MiB | 260.140 MiB |

The [runtime report](work/docs/runtime_report.md) explains how to reproduce the compression, partitioning and retained-layout comparisons.

## 12. Performance summary

The historical measurements used the supplied container limits.

| Workload | Measured result | Target |
|---|---:|---|
| Optimised rebuild, 18 December | 18m 13.470s | Met |
| Subsequent trial, 19 December | 21m 03.861s | Missed |
| March 2025 replacement | 160.7s | Met |
| August 2026 replacement | 179.0s | Met |
| November 2024 replacement | 135.2s | Met |
| Current-volume analyst report | 84.540s | Completed |
| Triple-volume analyst report | 135.652s | Completed |

The rebuild target was achievable but varied between executions. All three measured monthly replacements completed within three minutes using the monthly job timing boundary.

The original Pandas report completed at 0.025× and exhausted its assigned memory at 0.035×, 0.050×, current and triple volume.

Local Spark completed the analyst report at current and triple volume.

See the [runtime report](work/docs/runtime_report.md) for measurement boundaries, reproduction commands, Spark UI observations, tuning comparisons and file-layout experiments.

## 13. Recovery and troubleshooting

If a pipeline operation fails:

1. Check the terminal status and identify the affected operation.
2. Inspect the publication state and current Iceberg snapshots.
3. Determine which results remain visible to readers.
4. Follow the appropriate recovery procedure.
5. Reconcile the recovered data before releasing it for reporting.

Use the [recovery runbook](work/docs/runbooks/recovery.md) before retrying a failed publication.

Preserve historical exports, protected snapshots and recovery information until the incident has been resolved.

## 14. Stop the environment

```powershell
docker compose --profile history stop
```

Restart the environment using Step 2.

The generated historical exports and curated tables remain in persistent Docker volumes.

Avoid `docker compose down -v` because it removes persistent volumes and their stored data.

## Documentation

| Document | Purpose |
|---|---|
| [Data findings](work/docs/data_findings.md) | Data quality findings, business impact and reconciliation |
| [Architecture decisions](work/docs/decisions/) | Design decisions, alternatives and consequences |
| [Runtime report](work/docs/runtime_report.md) | Performance measurements, tuning and reproduction |
| [Promotion methodology](work/docs/promotion_methodology_comparison.md) | Differences between the original analyst report and curated results |
| [Client memo](work/docs/client_memo.md) | Business findings and recommendations for Nana |
| [Improvement](work/docs/improvement.md) | Promotion decision scorecard and its business value |
| [Promotion scorecard](work/docs/promotion_scorecard.html) | Interactive comparison of the 74 promotions |
| [Recovery runbook](work/docs/runbooks/recovery.md) | Failure recovery, rollback and safe reprocessing |
| [Module 5B handover](work/docs/module_5b_handover.md) | Protected historical references and downstream use |
| [Interrupted-write post-mortem](work/docs/postmortems/01_interrupted_write.md) | Interrupted publication and recovery |
| [Schema-change post-mortem](work/docs/postmortems/02_unexpected_schema_change.md) | Unexpected export changes and containment |