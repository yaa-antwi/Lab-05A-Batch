# Recovering a Kloud Kart batch pipeline

## Purpose

This runbook describes how to determine whether a batch operation completed, recover an interrupted publication, reprocess a business month and restore a curated table to a known-good version.

The recovery objective is to return the reporting tables to a consistent and verified state without losing historical exports, applying Finance corrections twice or invalidating the historical baseline required by Module 5B.

Run the commands from the project root using PowerShell.

## 1. Check the environment

Start the required services.

```powershell
docker compose --profile history up -d
```

Check the running containers.

```powershell
docker compose --profile history ps
```

Confirm that the historical exports and warehouse are accessible.

```powershell
docker compose exec spark bash -c "du -sh /home/jovyan/data/history /home/jovyan/lake/warehouse"
```

Check whether the Spark History Server responds.

```powershell
$apps = Invoke-RestMethod `
    "http://localhost:18080/api/v1/applications"

$apps.Count
```

The Spark History Server uses the supplied notebook image. Its inherited health check can report an unhealthy container because it expects a running notebook server.

If the History Server API responds and the application history is accessible, the inherited health check alone does not establish a History Server failure.

Check the service logs if the API is unavailable.

```powershell
docker compose --profile history logs --tail 50 spark-history
```

Do not regenerate the historical exports or remove Docker volumes as part of routine recovery.

## 2. Determine whether a run completed

Pause competing submissions and ask Adwoa to suspend report refreshes until the affected publication has been assessed.

Identify the affected operation, business month where applicable, run identifier and time of failure.

List recent job logs.

```powershell
Get-ChildItem work/logs -Filter "*.log" |
    Sort-Object LastWriteTime -Descending |
    Select-Object -First 10 Name, LastWriteTime
```

Inspect the affected run.

```powershell
$log = Read-Host "Affected log filename including .log"

Select-String `
    -LiteralPath (Join-Path work/logs $log) `
    -Pattern "RUN_ID=|SPARK_APP=|START write|READBACK|STATUS=|ERROR|DRY_RUN"
```

Interpret the result using the following checks.

| Observed condition | Interpretation | Required action |
|---|---|---|
| Terminal `STATUS=SUCCESS DURATION_SECONDS` with successful validation | The application completed normally. | Confirm the publication state and expected readbacks. |
| `STATUS=FAILED` | The application encountered an error. | Identify the cause and inspect any committed changes. |
| Missing terminal status | The application may have been interrupted or may still be running. | Check active processes and table history. |
| `BUSY` | Another operation holds an incompatible lock. | Wait for the active operation to finish. |
| `DRY_RUN` | The requested month was evaluated without publication. | Review the proposed changes before applying them. |
| `MISSED` | The operation completed outside its runtime target. | Investigate performance separately from data correctness. |

Inspect the publication control directory.

```powershell
docker compose exec -T spark `
    ls -lt /home/jovyan/lake/05a-control
```

For an operation that wrote curated tables, confirm that the corresponding verified publication record exists and that no unresolved publication remains.

A successful Spark stage alone does not establish successful publication of the entire pipeline.

## 3. Prevent competing operations

The pipeline uses cooperative file locks on the shared Docker lake volume.

Read-only operations can share a reader lock. Publication and recovery operations require exclusive access to the affected environment.

The submission runner also rejects competing submissions before starting another Spark process.

| Situation | Expected behaviour |
|---|---|
| Two writers start simultaneously | One writer acquires access. The competing writer is rejected. |
| A reader starts during publication | The reader is rejected while the exclusive lock is held. |
| A writer starts during a guarded read | The writer is rejected until the reader releases its lock. |
| A publication is interrupted | The operating system releases the process lock when its owning file descriptors close. The pending publication record remains available for inspection. |
| A new operation encounters an unresolved publication | Normal processing stops until recovery is completed. |

### Deadlock prevention

Consider a situation where several operators attempt to rebuild the same reporting tables while another operator is reprocessing a month.

Allowing each process to lock individual tables independently could leave one process waiting for a table held by another process that is itself waiting for the first process.

The pipeline reduces this risk by acquiring a common publication lock before modifying the curated tables. Lock acquisition is nonblocking. An incompatible request is rejected immediately instead of waiting indefinitely.

Recovery confirmation also acquires its own exclusive lock without nesting it inside another acquisition of the same lock.

A concurrency test using 100 simultaneous processes admitted one writer, rejected 99 competing requests and produced one test write.

These controls protect cooperating processes using the shared Docker volume. An external application that bypasses the guard can still modify a table. The pipeline therefore checks snapshot ownership and expected table versions as an additional safeguard.

Never delete a lock file to force access. Deleting it can allow another process to create a separate lock file while the original process still holds its existing lock.

## 4. Inspect an interrupted publication

Before attempting a retry, establish whether the failed application committed any changes.

```powershell
$review = "/home/jovyan/work/jobs/18_review_recovery.py"

docker compose run --rm spark python $review
```

The inspection reads the pending publication record, current table references, protected tags and recent snapshot history.

For each affected table, establish the following.

- The snapshot that was current before publication began.
- The snapshot currently referenced by `main`.
- The snapshot recorded after a completed write.
- The table being written when execution stopped.
- The run responsible for each relevant snapshot.
- Whether the protected Module 5B tag still references its approved snapshot.

Inspect the table marked as being written even when no completed write has been recorded. The application may have stopped between committing a snapshot and recording the result.

Use the snapshot referenced by `main` to establish the current table state. A previous rollback can make the current snapshot different from the most recently created snapshot.

### Decide which recovery path applies

| Publication state | Recovery action |
|---|---|
| No pending publication and no changes attributable to the failed run | Correct the underlying failure and rerun the affected operation. |
| No pending publication and a verified completion for the run | Check the resulting tables before deciding whether another execution is necessary. |
| Pending publication with all original snapshots unchanged | Confirm the unchanged state and complete recovery without rolling back a table. |
| Pending publication with one or more changed snapshots | Identify and restore the changes belonging to the interrupted run. |
| Snapshot ownership cannot be established | Stop recovery and investigate the table history. |
| An unrelated writer changed a table | Keep publication suspended and reconcile the intervening changes. |
| A protected historical reference is missing or has changed unexpectedly | Stop recovery and investigate before proceeding. |
| A newly created table has no previous snapshot | Escalate for a reviewed recovery decision. Do not automatically drop the table. |

## 5. Determine what Adwoa could have seen

Iceberg commits changes at the individual table level.

While a write is in progress, the application can create new data files before committing a snapshot. Readers using the Iceberg table continue to see the previously committed version until the new snapshot becomes current.

If the operation stops before committing, the uncommitted files remain outside the visible table state.

If the operation stops after committing one table but before committing the remaining tables, each committed table remains individually consistent. A direct reader accessing several tables could still encounter different publication versions.

The publication guard prevents cooperating readers from starting during an active write and blocks normal access when an unresolved publication remains.

Check the following before reporting the impact.

- Whether the promotion performance table changed.
- Whether its underlying order and clickstream tables changed.
- Whether the relevant snapshot was committed before Adwoa accessed the report.
- Whether the report was refreshed through a guarded operation or through direct table access.

If access history is unavailable, distinguish potential exposure from confirmed exposure.

### Interrupted-write rehearsal

An isolated rehearsal stopped a writer after five new Parquet files had been created.

The original table contained 74 records. Following termination, the original snapshot remained current and all 74 records remained visible.

The guarded reader refused access while the publication remained unresolved.

After confirming that the original snapshot was intact, recovery was completed and the operation was retried successfully. The replacement snapshot contained the expected 250,000 test records.

The temporary rehearsal resources were subsequently removed.

This rehearsal demonstrated the behaviour of an interrupted single-table write before commit. Multi-table recovery still requires inspection of every affected table.

## 6. Restore a table to a known-good snapshot

Keep other writers, maintenance operations and direct catalog changes suspended.

Before restoring a table, confirm that the proposed recovery snapshot belongs to the last verified publication.

Check that the current snapshot belongs to the interrupted run and that its parent is the intended recovery snapshot.

Keep snapshot identifiers as strings to preserve their full precision.

Restore the promotion report first if it changed. Restore the remaining affected tables in reverse commit order.

For each changed table, run the following.

```powershell
$review = "/home/jovyan/work/jobs/18_review_recovery.py"

$run = Read-Host "Pending run ID"

$table = Read-Host "Full table name including lake.curated"

$current = Read-Host "Reviewed current main snapshot ID"

$original = Read-Host "Verified pre-run snapshot ID"

docker compose run --rm spark python $review `
    --run-id $run `
    --restore $table $current $original

if ($LASTEXITCODE -ne 0) {
    throw "Stop recovery and review the table history."
}
```

The recovery operation validates the following conditions before changing the table.

- The table belongs to the affected publication.
- The supplied run identifier matches the pending publication.
- The current snapshot matches the reviewed snapshot.
- The proposed recovery snapshot matches the recorded original snapshot.
- The interrupted run owns the current snapshot.
- No intervening snapshot separates the current version from the intended recovery version.
- The original snapshot remains readable.

The operation uses Iceberg's `rollback_to_snapshot` procedure and checks that the restored snapshot becomes current.

A rollback changes the current data snapshot. Investigate separate schema, partition specification or table property changes independently.

Do not move the protected Module 5B tag to match the current table version.

## 7. Confirm restoration

Inspect the table history again after completing the required rollbacks.

```powershell
docker compose run --rm spark python `
    /home/jovyan/work/jobs/18_review_recovery.py
```

Confirm that every watched table has returned to its recorded original state.

Check that protected tags remain unchanged and that the recovered tables correspond to the previously verified business results.

Once these checks pass, confirm recovery.

```powershell
$review = "/home/jovyan/work/jobs/18_review_recovery.py"

$run = Read-Host "Reviewed pending run ID"

docker compose run --rm spark python $review `
    --run-id $run `
    --confirm

if ($LASTEXITCODE -ne 0) {
    throw "Recovery remains unresolved."
}
```

Confirmation checks every recorded original snapshot under an exclusive lock before archiving the pending publication record.

It does not perform a rollback.

If the failed operation never created a pending publication, skip this step.

Never remove the pending publication record manually to bypass recovery.

## 8. Recover a failed full rebuild

Identify and correct the cause of failure before submitting another rebuild.

| Failure | Investigation |
|---|---|
| Container ran out of memory | Check container limits, peak memory, persistence levels and competing workloads. |
| Insufficient disk space | Check available lake storage and temporary Spark storage. |
| Unexpected source column or type | Validate the changed export against the expected source schema. |
| Reconciliation failure | Identify the source, business month and outcome responsible for the difference. |
| Snapshot ownership failure | Investigate competing changes and establish the correct recovery version. |
| Interrupted publication | Complete the snapshot inspection and restoration procedure first. |

Check available storage when required.

```powershell
docker compose exec spark bash -c `
    "df -h /home/jovyan/data /home/jovyan/lake /tmp"
```

When recovery is complete and a full rebuild is required, run the guarded publication.

```powershell
$runner = "/home/jovyan/work/jobs/run_pipeline.py"

docker compose run --rm spark python $runner `
    full --live

if ($LASTEXITCODE -ne 0) {
    throw "Inspect the failed rebuild before proceeding."
}
```

Confirm that the source inventory remained stable, all expected tables were published, reconciliation succeeded and the read-back counts matched.

The full rebuild runtime target is under 20 minutes.

## 9. Reprocess one business month safely

Use monthly reprocessing when a failure or source correction can be isolated to a specific business month.

The historical processing range runs from October 2024 through September 2026.

### Check the source manifest

The source manifest identifies the exports required to reconstruct the selected business month.

Rebuild it when it is missing, stale or incompatible with the approved source inventory.

```powershell
$runner = "/home/jovyan/work/jobs/run_pipeline.py"

docker compose run --rm spark python $runner `
    manifest --live

if ($LASTEXITCODE -ne 0) {
    throw "Source manifest preparation failed."
}
```

An existing valid manifest can be reused.

### Preview the replacement

```powershell
$runner = "/home/jovyan/work/jobs/run_pipeline.py"

$month = Read-Host "Business month in YYYY-MM format"

docker compose run --rm spark python $runner `
    month $month --live

if ($LASTEXITCODE -ne 0) {
    throw "Monthly preview failed. Do not apply the replacement."
}
```

Review the proposed results.

- Confirm that the selected business month is correct.
- Check the source files identified for that month.
- Review incoming records, duplicate handling and exceptions.
- Check the applicable Finance corrections.
- Review changes to the promotion results.
- Confirm that the preview did not change any table snapshot.

Investigate unexpected differences before proceeding.

### Apply the replacement

Use the same business month and unchanged source inputs.

```powershell
docker compose run --rm spark python $runner `
    month $month --apply --live

if ($LASTEXITCODE -ne 0) {
    throw "Inspect the interrupted or failed monthly publication."
}
```

The monthly operation uses an explicit business-month overwrite condition. Repeating the operation reconstructs the selected month instead of appending another copy of its records.

The global promotion table is replaced only when the recalculated results change. Promotions crossing a month boundary require particular attention because replacing one month can change the overall promotion result.

### Validate the replacement

Confirm that the selected month contains the expected records and that other business months remain unchanged.

Check the following six tables.

| Table | Required check |
|---|---|
| `fact_clickstream_event` | Event records agree with the reconstructed month. |
| `fact_order_line_original` | Historical order versions remain complete. |
| `fact_order_line_corrected` | Current order lines and applied discounts agree with the approved rules. |
| `finance_correction_audit` | Corrections retain their correct application status. |
| `source_reconciliation_counts` | Source totals reconcile with the reconstructed month. |
| `source_exceptions` | Exceptions remain accounted for without duplication. |

The monthly reprocessing runtime target is under three minutes for an applied replacement.

A successful dry run does not establish that the applied replacement meets this target.

## 10. Respond to an unexpected source schema change

A new export may contain a renamed column, missing field, incompatible data type or changed business meaning.

The primary risk is accepting a changed field and producing incorrect promotion or revenue figures without reporting a failure.

When a schema change is detected, follow these steps.

1. Identify the affected export, source system, column, expected data type and received data type.
2. Confirm that the new export was included in the source inventory and validation checks.
3. Preserve the original export without editing it.
4. Determine whether the change affected an existing publication.
5. Confirm the field's meaning, units, permitted null values and effective date with the source owner.
6. Obtain a corrected export or introduce an explicitly reviewed schema and mapping for the new version.
7. Validate both the older export and the new export.
8. Refresh the source manifest if the inventory has changed.
9. Reprocess the affected months or perform a full rebuild if the impact cannot be isolated.

Do not silently replace missing required columns with null values, automatically merge incompatible schemas or assume that a renamed field retains its original meaning.

If an incompatible export was accepted by an earlier run, treat the resulting publication as potentially incorrect and inspect its snapshots before resuming reporting.

## 11. Manage cached data after a failure

The full rebuild and monthly reprocessing jobs persist selected intermediate DataFrames to avoid repeating expensive transformations.

Large intermediate datasets use local disk storage. Other reusable datasets can use both memory and disk.

During normal execution, each tracked DataFrame is released using `unpersist(blocking=True)` before the Spark session stops.

The cleanup is attempted inside a `finally` block following successful execution and handled exceptions.

| Failure condition | Cache behaviour | Recovery action |
|---|---|---|
| Successful completion | Tracked cached partitions are released during normal cleanup. | No manual cache cleanup is normally required. |
| Handled application failure | The cleanup block attempts to release persisted DataFrames. | Resolve the reported failure and inspect publication state. |
| Abrupt process termination | The application may stop before executing its cleanup block. | Confirm that the failed process has stopped and inspect temporary storage if required. |
| Container removal | Temporary data stored exclusively in the container's writable layer is removed with the container. | Confirm that the shared source and warehouse volumes remain available. |
| Laptop shutdown or Docker restart | The previous Spark application's in-memory cache is unavailable. | Restart the services and inspect the publication state before retrying. |

A subsequent Spark application rebuilds its required intermediate datasets from the retained inputs.

Cached intermediate data must never be treated as a recovery copy.

Clearing a Spark cache does not reverse a committed table write, restore a previous snapshot or resolve an unfinished publication.

Do not manually delete warehouse directories, raw exports, protected snapshots or active Spark temporary files to resolve a cache-related problem.

## 12. Clean up abandoned files

An interrupted Iceberg write can leave data files that were created before the application committed a snapshot.

These files require separate investigation from Spark's temporary cache.

Complete publication recovery before starting maintenance.

Preview the available maintenance actions.

```powershell
docker compose run --rm spark python `
    /home/jovyan/work/jobs/11_maintain_iceberg.py
```

Review the orphan-file candidates for the affected table.

The live maintenance procedure uses a seven-day safety window to reduce the risk of removing files belonging to active or recently interrupted operations.

Recently abandoned files may therefore remain temporarily in storage.

Schedule another inspection after the safety window has passed.

Only apply orphan cleanup when all proposed candidates for the selected table have been confirmed as abandoned and the reviewed preview remains valid.

```powershell
$shortName = Read-Host "Reviewed table name without lake.curated"

$preview = Read-Host "Full container path of the reviewed maintenance preview"

docker compose run --rm spark python `
    /home/jovyan/work/jobs/11_maintain_iceberg.py `
    --apply orphans `
    --table $shortName `
    --preview $preview

if ($LASTEXITCODE -ne 0) {
    throw "Review the maintenance failure before retrying."
}
```

Run the maintenance preview again.

```powershell
docker compose run --rm spark python `
    /home/jovyan/work/jobs/11_maintain_iceberg.py
```

Confirm that the reviewed candidates have been removed and that the required snapshots remain accessible.

Do not expire snapshots merely to recover from an interrupted write.

Files belonging to retained historical snapshots and protected tags must remain available.

## 13. Verify the recovered business results

Recalculate and compare the promotion performance results.

```powershell
docker compose run --rm spark python `
    /home/jovyan/work/jobs/run_pipeline.py `
    verify --live

if ($LASTEXITCODE -ne 0) {
    throw "Verification failed. Keep report refreshes suspended."
}
```

For the unchanged cohort_1 historical exports, use the following values as reference points.

| Measure | Expected result |
|---|---:|
| Curated clickstream events | 107,493,310 |
| Historical order-line versions | 5,310,290 |
| Current corrected order lines | 5,089,479 |
| Finance correction records | 1,891 |
| Applied corrections | 1,884 |
| Duplicate corrections | 2 |
| Unmatched corrections | 5 |
| Products | 1,200 |
| Promotions | 74 |
| Source exceptions | 430,078 |
| Promotion performance rows | 74 |

Confirm that corrected non-cancelled historical sales total GHS 6,008,025,112.19 and that the Finance correction reduces the reported sales for promotion FS2603A by GHS 337,039.56.

These reference values apply to the approved historical inputs and business rules. Legitimate new exports or approved corrections can change them. Reconcile any such change before accepting a replacement baseline.

Before resuming reporting, confirm that:

- All affected tables have passed their read-back checks.
- Source totals reconcile.
- No unexpected duplicate records were introduced.
- Finance corrections were applied exactly once.
- Promotion results match the recalculated results.
- Unaffected business months remain unchanged.
- No unresolved publication remains.
- All nine protected Module 5B references remain unchanged.

Inform Nana and Adwoa which figures were affected, whether previously distributed reports require replacement and when normal reporting can resume.

## 14. Perform recovery rehearsals safely

Use the isolated trial warehouse when rehearsing recovery procedures.

Inspect the trial publication using the following command.

```powershell
docker compose run --rm `
    -e KK_TRIAL=1 `
    spark spark-submit `
    --conf spark.sql.catalog.lake.warehouse=/home/jovyan/lake/05a-trial/warehouse `
    /home/jovyan/work/jobs/18_review_recovery.py
```

For trial rollback and confirmation, retain the same trial configuration and supply the reviewed recovery arguments.

The trial environment uses a separate publication control directory.

```text
/home/jovyan/lake/05a-control/trial
```

Omit `--live` when using the pipeline runner for trial operations.

Do not run live maintenance procedures against trial tables.

A rehearsal must leave the live curated tables and protected Module 5B references unchanged.

## 15. Close the incident

Prepare a separate blameless post-mortem within one day of each incident drill.

Record the following information.

- The sequence of events in UTC.
- The affected operation and business period.
- How the failure was detected.
- Which reporting figures were affected.
- Whether Adwoa could have accessed an incomplete result.
- How the correct table state was established.
- The recovery actions performed.
- What the runbook handled correctly.
- Which instructions were missing or unclear.
- The contributing technical and operational factors.
- The corrective actions completed.
- Any deferred cleanup and its scheduled review date.

Update this runbook whenever an incident identifies a missing recovery step or an unsafe assumption.