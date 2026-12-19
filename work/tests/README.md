# Running the 05A checks

Run PowerShell from the project root with the Spark service started. The documented suite contains 16 test scripts and `data_factory.py`, which provides small temporary fixtures. Use the script entry points because several checks use their own runners.

## Routine checks

Run the blocks in order from the project root. Each stops on the first error. Keep Python assertions enabled.

### Group A · Syntax

```powershell
docker compose exec -T spark python -m compileall -q /home/jovyan/work/common /home/jovyan/work/jobs /home/jovyan/work/tests /home/jovyan/work/diagnostics
if ($LASTEXITCODE -ne 0) { throw "Compilation failed" }
```

### Groups B and C · Python checks

```powershell
$tests = "/home/jovyan/work/tests"
$checks = @(
    "test_run_logging", "test_pipeline", "test_write_guard",
    "test_extract_contract", "test_drill_changed_export"
)
foreach ($name in $checks) {
    Write-Host "Running $name"
    docker compose exec -T spark python "$tests/$name.py"
    if ($LASTEXITCODE -ne 0) { throw "Failed $name" }
}
```

The first three cover logging, timing and writer admission. The concurrency test starts 100 local processes. The last two use PyArrow to check export contracts and a changed field.

### Groups D through F · Spark checks

Use `spark-submit` so the driver can import PySpark in the lab container. Run the full block or select one group by editing the last line.

```powershell
$groups = @{
    D = @("test_schemas", "test_source_readers", "test_01_profile_source_data")
    E = @("test_validation", "test_reconciliation")
    F = @("test_promotion_rules", "test_iceberg_guard", "test_monthly_catalog_isolation", "test_iceberg_drop_column")
}
function Invoke-Lab05ASparkChecks([string[]]$GroupsToRun) {
    foreach ($group in $GroupsToRun) {
        if (-not $groups.ContainsKey($group)) { throw "Unknown group $group" }
        foreach ($name in $groups[$group]) {
            Write-Host "Running $name"
            docker compose exec -T spark spark-submit "/home/jovyan/work/tests/$name.py"
            if ($LASTEXITCODE -ne 0) { throw "Failed $name" }
        }
    }
}
Invoke-Lab05ASparkChecks -GroupsToRun D,E,F
```

For Group E alone, use `Invoke-Lab05ASparkChecks -GroupsToRun E`. Expect four validation checks and eight reconciliation checks. Group D intentionally exercises failed inputs. Check the final test result. The three Iceberg tests in Group F each use their own temporary catalog. The catalog isolation test also reads the live namespace list. Each test stops Spark before its temporary directory is removed.

To run only the two revised tests in PowerShell, use the following block from the project root.

```powershell
foreach ($name in "test_monthly_catalog_isolation", "test_iceberg_drop_column") {
    docker compose exec -T spark spark-submit "/home/jovyan/work/tests/$name.py"
    if ($LASTEXITCODE -ne 0) { throw "Failed $name" }
}
```

## Controlled interruption

Run separately with no competing workloads. The drill starts a temporary local writer, terminates its process group and verifies recovery and cleanup. The parent is a Python process that launches its own Spark submissions.

```powershell
docker compose exec -T spark python /home/jovyan/work/tests/test_interrupted_write.py
```

## Trial month comparison

Use immediately after a successful trial month apply against an earlier trial full build. Replace FULL_RUN_ID with that Job 04 ID and use the applied month. This check requires the trial journals and retained snapshots. Keep it separate from the timed apply. A successful comparison prints MONTH_PARITY with differences=0.

```powershell
docker compose exec -T spark spark-submit --conf spark.sql.catalog.lake.warehouse=/home/jovyan/lake/05a-trial/warehouse /home/jovyan/work/tests/test_month_reprocessing.py 2025-03 FULL_RUN_ID
```

The separate historical diagnostic in work/diagnostics/verify_monthly_equivalence.py requires the original before-and-after evidence. A newly captured snapshot cannot establish an earlier state.
