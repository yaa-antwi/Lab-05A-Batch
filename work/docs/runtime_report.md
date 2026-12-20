# Batch runtime and performance report

## Target

Kloud Kart requires two years of historical shopper activity and orders to be processed within the following limits.

| Workload | Target |
|---|---|
| Full historical rebuild | Under 20 minutes |
| Single business-month replacement | Under 3 minutes |
| Monthly correctness | Other months remain unchanged |
| Promotion reporting | Support current and triple data volume |

The fastest measured optimised rebuild completed in 18 minutes 13.470 seconds. A subsequent trial completed in 21 minutes 3.861 seconds. The rebuild target was achievable, although the measured runs did not consistently meet it.

All three measured monthly replacements completed within three minutes. All 18 monthly equivalence comparisons passed.

The local Spark environment completed the analyst report at current and triple volume. I recommend retaining the existing environment and monitoring rebuild duration before committing to additional computing capacity.

## Method

### Hardware / container spec

I used the supplied Docker environment on Windows with WSL2 and the `cohort_1` exports covering 1 October 2024 to 30 September 2026.

| Resource | Pandas | Spark |
|---|---:|---:|
| CPU limit | 2 | 4 |
| Memory limit | 2 GiB | 6 GiB |
| Additional swap allowance | 0 | 0 |
| Driver memory | Not applicable | 4 GiB |
| Execution | Single Python process | Spark 4.1.2, local mode |

The curated tables use Apache Iceberg 1.11.0.

The starting Spark configuration used 200 shuffle partitions, Adaptive Query Execution enabled and a maximum input partition size of 128 MiB.

### What was timed, from which event to which event

| Workload | Start | End |
|---|---|---|
| Pandas report | Analyst process launch | Completion or termination |
| Spark analyst workload | Start of source reading | Report written |
| Spark total elapsed time | Benchmark initialisation | Spark session shutdown |
| Full rebuild | Pipeline runner start | Submitted application exits |
| Monthly replacement | Monthly job entry | Terminal status after publication and verification |
| Layout queries | Query execution begins | Aggregate results returned |
| Compression write | Experimental table write begins | Write completes |
| Maintenance | Maintenance operation begins | Operation completes |

The full rebuild includes startup, source reading, transformations, reconciliation, Iceberg publication, read-back validation and shutdown.

Monthly timings cover applied replacements. The source-file manifest took 86.9 seconds to prepare separately.

I recorded peak container memory and checked the out-of-memory termination status during the Pandas benchmarks.

For layout measurements, I recorded active data-file sizes separately from Spark query input bytes. The retained-layout diagnostic associated each measured query with newly completed Spark stages and excluded skipped or previously completed stages.

### Intermediate data persistence

The full rebuild persists intermediate datasets that are reused during validation and publication.

| Dataset | Storage level | Purpose |
|---|---|---|
| Normalised clickstream | DISK_ONLY | Limit memory pressure during repeated processing |
| Order history | MEMORY_AND_DISK | Reuse order versions |
| Current and corrected orders | MEMORY_AND_DISK | Support Finance and promotion calculations |
| Finance correction audit | MEMORY_AND_DISK | Reuse correction outcomes |
| Reconciliation counts | MEMORY_AND_DISK | Support validation and publication |
| Source exceptions | DISK_ONLY | Limit additional memory pressure |
| Promotion performance | MEMORY_AND_DISK | Support comparison and publication |

`DISK_ONLY` stores persisted partitions on local disk. `MEMORY_AND_DISK` uses available memory and stores remaining partitions on disk.

### Cache lifecycle

Jobs 04 and 05 manage persisted DataFrames through the following lifecycle.

1. Persist intermediate results required by multiple operations.
2. Materialise the required partitions through a Spark action.
3. Reuse the results during transformation, validation and publication.
4. Complete the required writes and read-back checks.
5. Release tracked DataFrames using `unpersist(blocking=True)`.
6. Stop the Spark session.

Cleanup runs inside `finally` blocks after successful execution or handled failures.

Using `blocking=True` makes Spark wait for the persisted blocks to be removed before continuing. This helps control resource consumption within the 6 GiB container limit.

The timed layout comparisons use separate query executions to measure the retained file layouts.

### Runs, warm or cold, and which figure is reported

| Measurement | Runs | Reported figure |
|---|---:|---|
| Original guarded rebuild | 2 | Median and worst |
| Optimised rebuild comparison | 1 | Observed duration |
| Subsequent rebuild trial | 1 | Observed duration |
| Monthly replacement | 1 per month | Observed duration |
| Pandas benchmark | 1 per scale | Completion or termination time |
| Spark analyst benchmark | 1 per scale | Workload and total duration |
| Partition layout queries | 1 warm-up and 3 measured | Median |
| Compression read queries | 1 warm-up and 3 measured | Median and worst |
| Compaction read queries | 1 warm-up and 3 measured | Median and worst |

The warm rebuild reused an existing trial warehouse. I did not clear the operating system's filesystem cache between executions.

The retained compression and compaction comparisons alternated execution order.

The samples were too small to estimate p95 reliably. A dash indicates that no reliable percentile is reported.

### How to reproduce

Run the following commands from the project root using PowerShell and Docker.

Configure `.env` with the assigned cohort and retain the supplied container resource limits.

```powershell
docker compose up -d spark

$jobs = '/home/jovyan/work/jobs'
$diagnostics = '/home/jovyan/work/diagnostics'
$runner = "$jobs/run_pipeline.py"
```

Use the existing generated exports. Generate missing datasets in separate directories without overwriting historical inputs.

#### Historical rebuild

Run the rebuild in the isolated trial warehouse.

```powershell
docker compose run --rm spark python `
    $runner full --label trial

if ($LASTEXITCODE -ne 0) {
    throw 'Trial rebuild failed'
}
```

Repeat against the existing trial warehouse for a warm measurement.

```powershell
docker compose run --rm spark python `
    $runner full --label warm

if ($LASTEXITCODE -ne 0) {
    throw 'Warm rebuild failed'
}
```

Record the runner's `ELAPSED` and `RESULT` values.

The runner invokes `spark-submit` internally and checks the assigned container limits. Omitting `--live` keeps these rebuilds in the separate trial warehouse.

A successful application can still exceed its runtime target. Check the reported result as well as the exit code.

#### Monthly replacement

Prepare the trial source-file manifest after completing a trial rebuild.

```powershell
docker compose run --rm spark python `
    $runner manifest

if ($LASTEXITCODE -ne 0) {
    throw 'Manifest preparation failed'
}
```

Preview and apply the selected months.

```powershell
foreach ($month in '2025-03','2026-08','2024-11') {

    docker compose run --rm spark python `
        $runner month $month

    if ($LASTEXITCODE -ne 0) {
        throw "Preview failed for $month"
    }

    docker compose run --rm spark python `
        $runner month $month --apply

    if ($LASTEXITCODE -ne 0) {
        throw "Replacement failed for $month"
    }
}
```

Record the monthly job's terminal `DURATION_SECONDS` to reproduce the measurement boundary used in this report. Record the runner's elapsed time separately.

The original monthly measurements used the historical warehouse before the Module 5B baseline was protected. These reproduction commands use the isolated trial warehouse.

#### Historical equivalence

The historical comparison requires the original pre-replacement verification, matching protected baseline and retained Iceberg snapshots.

Supply the verification filename captured before the monthly replacements.

```powershell
$before = Read-Host 'Pre-replacement verification filename'

docker compose exec spark spark-submit `
    "$diagnostics/verify_monthly_equivalence.py" `
    --before $before

if ($LASTEXITCODE -ne 0) {
    throw 'Monthly equivalence verification failed'
}
```

The diagnostic compares six tables across the three selected business months.

It checks differences in both directions and preserves duplicate counts. The reconciliation comparison excludes `built_at` and `run_id` because these identify the processing execution.

The expected result is 18 successful comparisons with zero missing or additional business records.

#### Benchmark datasets

| Dataset | Scale |
|---|---:|
| dev | 0.020× |
| benchmark_0025 | 0.025× |
| benchmark_0035 | 0.035× |
| benchmark_005 | 0.050× |
| history | 1× |
| history_3x | 3× |

The supplied generator supports scales up to 2×. The separate triple-volume generator extends the permitted scale to 3×.

For a missing benchmark dataset, supply its name and scale from the table above.

```powershell
$dataset = Read-Host 'Benchmark dataset name'
$scale = Read-Host 'Generator scale'

docker compose run --rm spark python `
    /home/jovyan/tools/generate_history.py `
    --cohort cohort_1 `
    --scale $scale `
    --out "/home/jovyan/data/$dataset"
```

For the triple-volume dataset, use the extended generator only when the destination is absent.

```powershell
docker compose run --rm `
    --volume "${PWD}/generate_history_3x.py:/tmp/generate_history_3x.py:ro" `
    spark python /tmp/generate_history_3x.py `
    --cohort cohort_1 `
    --scale 3 `
    --out /home/jovyan/data/history_3x
```

#### Pandas capacity benchmark

Run each scale under the supplied 2 GiB memory limit.

```powershell
foreach ($dataset in 'dev','benchmark_0025','benchmark_0035',
                         'benchmark_005','history','history_3x') {

    docker compose --profile baseline run --rm pandas `
        "$jobs/14_benchmark_pandas.py" `
        --dataset $dataset

    Write-Host "$dataset exit code $LASTEXITCODE"
}
```

Record the elapsed time, peak memory and termination reason for each scale.

An unsuccessful exit requires inspection of the recorded status before classifying it as memory exhaustion.

#### Spark analyst benchmark

Compare the equivalent Spark calculation with the successful 0.025× Pandas output.

```powershell
$reference = Read-Host 'Container path to the 0.025x Pandas report'

docker compose run --rm spark spark-submit `
    "$jobs/15_benchmark_spark.py" `
    --dataset benchmark_0025 `
    --validate-counts `
    --reference $reference

if ($LASTEXITCODE -ne 0) {
    throw 'Analyst report comparison failed'
}
```

Measure the current and triple-volume workloads.

```powershell
foreach ($dataset in 'history','history_3x') {

    docker compose run --rm spark spark-submit `
        "$jobs/15_benchmark_spark.py" `
        --dataset $dataset

    if ($LASTEXITCODE -ne 0) {
        throw "Benchmark failed for $dataset"
    }
}
```

Record the workload duration, total elapsed time, peak memory and completed-stage metrics.

#### Spark configuration comparison

Use the same successful full-volume Spark report as the reference for all four configurations.

```powershell
$reference = Read-Host 'Container path to the 1x Spark report'

foreach ($config in @(
    '200 true 134217728',
    '32 true 134217728',
    '200 false 134217728',
    '200 true 67108864'
)) {

    $shuffle, $aqe, $bytes = $config.Split(' ')

    docker compose run --rm spark spark-submit `
        --conf "spark.sql.shuffle.partitions=$shuffle" `
        --conf "spark.sql.adaptive.enabled=$aqe" `
        --conf "spark.sql.files.maxPartitionBytes=$bytes" `
        "$jobs/15_benchmark_spark.py" `
        --dataset history `
        --reference $reference

    if ($LASTEXITCODE -ne 0) {
        throw "Tuning comparison failed for $config"
    }
}
```

Compare durations only after confirming that each configuration produces the same report.

#### Iceberg inspection and partition evolution

These operations require the historical warehouse and its matching protected baseline.

Inspect the existing table schemas, partition specifications, Finance corrections and historical tags.

```powershell
docker compose exec spark spark-submit `
    "$jobs/13_evolve_curated_tables.py" `
    --inspect
```

Run the isolated schema and partition evolution experiment.

```powershell
docker compose exec spark spark-submit `
    "$jobs/13_evolve_curated_tables.py" `
    --experiment
```

The experiment uses a separate Iceberg table and checks that the protected historical references remain unchanged.

#### Finance time travel

The Finance comparison requires the existing historical warehouse, the matching local `module_5b_baseline.json` and the protected `module_5b_baseline` tags.

A fresh installation must complete the historical verification and baseline preparation described in the README before running this comparison.

```powershell
docker compose exec spark spark-submit `
    "$jobs/19_finance_time_travel.py"

if ($LASTEXITCODE -ne 0) {
    throw 'Finance time-travel verification failed'
}
```

Job 19 reads the protected versions of four Iceberg tables using `versionAsOf`.

- `fact_order_line_original`
- `fact_order_line_corrected`
- `finance_correction_audit`
- `fact_promotion_performance`

It selects the latest original version of each order line, matches it to the corrected version and checks that Finance changed only the permitted values.

It then recalculates promotion sales using the same business timestamps, categories, promotion windows and cancellation rules.

Check the following results against the historical handover.

| Verification | Expected result |
|---|---:|
| Current order lines matched | 5,089,479 |
| Finance instructions applied | 1,884 |
| Duplicate instructions | 2 |
| Unmatched instructions | 5 |
| Applied discounts and reasons match | Pass |
| Promotions verified | 74 |
| Promotions with changed sales | 1 |
| Historical tags and current snapshots stable | Pass |

The comparison reconstructs the before-and-after figures from the protected original and corrected table versions. It does not publish changes to the curated tables.

#### Compression and maintenance

Compare compression configurations using isolated experimental tables.

```powershell
docker compose exec spark spark-submit `
    "$jobs/16_benchmark_compression.py"
```

Demonstrate snapshot expiry and orphan cleanup using a disposable experimental table.

```powershell
docker compose exec spark spark-submit `
    "$jobs/17_demonstrate_maintenance.py"
```

#### Compaction and compression read measurements

Use the successful compaction record and the matching retained compression tables.

```powershell
$maintenance = Read-Host 'Successful compaction evidence filename'
$pair = Read-Host 'Compression experiment pair identifier'

docker compose exec spark spark-submit `
    "$diagnostics/measure_layout_reads.py" `
    --maintenance-evidence $maintenance `
    --pair $pair

if ($LASTEXITCODE -ne 0) {
    throw 'Layout read measurement failed'
}
```

The diagnostic compares query results, measures duration and input bytes, and checks that protected historical references remain unchanged.

The original compaction snapshots and compression tables must still be available.

## Results

### Historical processing

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---:|---:|---:|---:|---|
| Full rebuild before optimisation | 2 | 20m 28.577s | — | 20m 34.170s | No |
| Optimised rebuild, 18 December | 1 | 18m 13.470s | — | 18m 13.470s | Yes |
| Subsequent trial, 19 December | 1 | 21m 03.861s | — | 21m 03.861s | No |
| March 2025 replacement | 1 | 160.7s | — | 160.7s | Yes |
| August 2026 replacement | 1 | 179.0s | — | 179.0s | Yes |
| November 2024 replacement | 1 | 135.2s | — | 135.2s | Yes |
| All three monthly replacements | 3 | 160.7s | — | 179.0s | Yes |

The successful optimised rebuild finished 106.530 seconds inside the target. The subsequent trial exceeded the target by 63.861 seconds.

Both executions completed publication and read-back validation.

The corresponding application durations were 1,089.9 seconds and 1,259.5 seconds. The pipeline runner includes the additional submission and process-exit time.

The three monthly previews took 129.0 seconds, 171.0 seconds and 121.0 seconds respectively. Only applied replacements were used to assess the monthly target.

August had the smallest margin, completing one second inside the limit.

### Historical output verification

| Curated table | Verified rows |
|---|---:|
| Shopper events | 107,493,310 |
| Original order-line versions | 5,310,290 |
| Current corrected order lines | 5,089,479 |
| Finance correction audit | 1,891 |
| Products | 1,200 |
| Promotions | 74 |
| Source reconciliation counts | 55 |
| Source exceptions | 430,078 |
| Promotion performance | 74 |

All 113,236,843 source records were accounted for across the transactional and reference datasets.

The curated tables serve different purposes and contain overlapping populations. Their row counts cannot be added together to calculate the source total.

### Monthly replacement correctness

| Business month | Tables compared | Missing or changed rows | Additional or changed rows | Result |
|---|---:|---:|---:|---|
| March 2025 | 6 | 0 | 0 | Passed |
| August 2026 | 6 | 0 | 0 | Passed |
| November 2024 | 6 | 0 | 0 | Passed |
| **Total** | **18** | **0** | **0** | **Passed** |

All 18 comparisons matched the corresponding full-rebuild results.

The product, promotion and promotion-performance snapshot references remained unchanged between the compared historical states.

### Pandas capacity

| Scale | Peak memory | Elapsed time | Result |
|---|---:|---:|---|
| 0.020× | 1,604.74 MiB | 37.956s | Completed |
| 0.025× | 1,759.27 MiB | 36.353s | Completed |
| 0.035× | 2,048 MiB | 31.195s | Memory exhausted |
| 0.050× | 2,048 MiB | 35.443s | Memory exhausted |
| 1× | 2,048 MiB | 35.354s | Memory exhausted |
| 3× | 2,048 MiB | 11.781s | Memory exhausted |

The largest successful scale tested was 0.025×. It processed 2,701,380 events and 133,211 order lines and produced 74 promotion results.

At 0.035×, the process exhausted the available memory during clickstream processing.

The supplied analyst script retains individual DataFrames before combining them. The decoded source data and combined result can occupy memory simultaneously. Subsequent joins require additional memory.

Under the assigned 2 GiB limit, the observed capacity boundary lies between 0.025× and 0.035×.

The unsuccessful durations represent time to termination.

### Spark analyst report

| Scale | Workload | Total elapsed | Peak memory | Result |
|---|---:|---:|---:|---|
| 0.025× | 68.632s | 83.388s | 1,841.91 MiB | 74 rows, zero differences from Pandas |
| 1× | 79.205s | 84.540s | 3,555.75 MiB | 74 rows |
| 3× | 127.365s | 135.652s | 2,874.75 MiB | 74 rows |

Pandas completed the smaller shared dataset faster.

Spark completed both the current and triple-volume analyst reports within the supplied resource limits. Tripling the generated volume increased the measured Spark workload duration by approximately 60.8%.

The comparison establishes that local Spark can handle the tested reporting workload. It does not establish the runtime of a complete triple-volume historical rebuild.

### Spark UI observations

| Completed-stage measure | 1× | 3× |
|---|---:|---:|
| Stages | 12 | 13 |
| Tasks | 9,522 | 9,645 |
| Input reported by Spark | 189.49 MiB | 414.46 MiB |
| Shuffle read | 2.96 MiB | 7.93 MiB |
| Shuffle write | 2.95 MiB | 7.92 MiB |
| Memory spill | 0 MiB | 0 MiB |
| Disk spill | 0 MiB | 0 MiB |
| Cumulative task garbage collection | 4.425s | 9.566s |

Shuffle movement remained below 8 MiB in each direction at triple volume. Neither measured workload recorded memory or disk spill.

The completed stages show that the analyst workload handled larger input volumes without a substantial increase in task count.

![Completed jobs for the triple-volume analyst report](../evidence/spark-ui/spark_3x_completed_jobs.png)

![Completed stages for the triple-volume analyst report](../evidence/spark-ui/spark_3x_completed_stages.png)

[View the adaptive execution plan](../evidence/spark-ui/spark_3x_adaptive_execution_dag.svg)

### Uneven task distribution

| Stage | Tasks | Median task | Slowest task | Slowest / median |
|---|---:|---:|---:|---:|
| 1× clickstream, stage 4 | 303 | 159 ms | 6,108 ms | 38.42× |
| 3× clickstream, stage 6 | 332 | 420 ms | 5,342 ms | 12.72× |
| 1× orders, stage 5 | 9 | 1,370 ms | 2,127 ms | 1.55× |
| 3× orders, stage 5 | 10 | 3,599 ms | 4,388 ms | 1.22× |

At current volume, the largest clickstream task read 5,315,467 records against a median of 43,059.

At triple volume, the largest task read 6,297,434 records against a median of 131,103.

The clickstream stages showed substantially more uneven input distribution than the order stages. The low shuffle volumes and absence of spill suggest that uneven source reading was an important contributor to the difference in task durations.

![Current-volume clickstream task distribution](../evidence/spark-ui/spark_1x_clickstream_task_metrics.png)

![Triple-volume clickstream task distribution](../evidence/spark-ui/spark_3x_clickstream_task_metrics.png)

## Before / after

### Spark configuration tuning

The control used 200 shuffle partitions, Adaptive Query Execution enabled and 128 MiB maximum input partitions.

All four configurations matched the same 74-row reference report.

| Query / stage | Before | After | Change |
|---|---:|---:|---|
| Shuffle partitions, 200 to 32 | 150.934s | 161.237s | 10.303s slower |
| Adaptive execution, enabled to disabled | 150.934s | 174.397s | 23.463s slower |
| Maximum input partition size, 128 to 64 MiB | 150.934s | 161.387s | 10.453s slower |
| Adaptive execution disabled, completed tasks | 9,522 | 10,188 | 666 more |
| Adaptive execution disabled, shuffle read | 2.956 MiB | 5.003 MiB | 2.047 MiB more |
| Adaptive execution disabled, shuffle write | 2.949 MiB | 3.955 MiB | 1.006 MiB more |
| Smaller input partitions, scan tasks | 303 | 611 | 308 more |
| Smaller input partitions, median event task | 366 ms | 199 ms | 167 ms shorter |

Reducing input partition size shortened individual tasks but more than doubled the number of scan tasks. Overall processing took longer.

Disabling adaptive execution increased task count, shuffle movement and duration.

I retained 200 shuffle partitions, Adaptive Query Execution and the 128 MiB maximum input partition size.

The earlier 79.205-second analyst workload used a different launch path and session. The tuning comparison uses its own control measurement.

### Full rebuild optimisation

The first two guarded comparison runs took 1,222.983 seconds and 1,234.170 seconds.

I used the second run as the comparison because it wrote into an existing trial warehouse.

| Query / stage | Before | After | Change |
|---|---:|---:|---|
| Source reading | 50.5s | 42.4s | 8.1s faster |
| Clickstream processing | 610.1s | 513.4s | 96.7s faster |
| Resend verification | Approximately 114.6s | Approximately 70.3s | 44.3s faster |
| Orders and Finance | 83.7s | 90.3s | 6.6s slower |
| Reconciliation | 45.6s | 48.0s | 2.4s slower |
| Promotion performance | 67.2s | 56.5s | 10.7s faster |
| Iceberg writes | 361.9s | 327.8s | 34.1s faster |
| **End-to-end rebuild** | **1,234.170s** | **1,093.470s** | **140.700s faster** |

The optimised implementation requests a broadcast of distinct resend identifiers when the population is between one and 500,000.

The measured run contained 429,495 resend identifiers. Each matched an original event, with zero differences across the 11 compared fields.

Resend verification forms part of clickstream processing. Counting both savings separately would overstate the improvement.

The successful optimised execution reduced total duration by 11.4%. Other stages also changed, so the individual contribution of the broadcast hint cannot be isolated.

### Subsequent rebuild variability

The subsequent trial used the same assigned resource limits, 200 shuffle partitions, adaptive execution and the resend broadcast hint.

| Query / stage | Before | After | Change |
|---|---:|---:|---|
| Source reading | 42.4s | 47.6s | 5.2s slower |
| Clickstream processing | 513.4s | 617.7s | 104.3s slower |
| Orders and Finance | 90.3s | 84.5s | 5.8s faster |
| Reconciliation | 48.0s | 46.0s | 2.0s faster |
| Promotion performance | 56.5s | 64.7s | 8.2s slower |
| Iceberg writes | 327.8s | 383.2s | 55.4s slower |
| **End-to-end rebuild** | **1,093.470s** | **1,263.861s** | **170.391s slower** |

Clickstream processing and Iceberg publication accounted for most of the additional duration.

Both runs completed their data checks. The measurements establish runtime variability but do not isolate its underlying cause.

### Schema and partition evolution

I used an isolated Iceberg table containing 16,351,581 events from July to September 2026.

| State | Schema ID | Partition specification ID | Files | Records | Stored size |
|---|---:|---:|---:|---:|---:|
| Monthly layout | 0 | 0 | 3 | 16,351,581 | 255.159 MiB |
| Schema evolved | 1 | 0 | 3 | 16,351,581 | 255.159 MiB |
| Category partition added | 1 | 1 | 3 | 16,351,581 | 255.159 MiB |
| August replaced | 1 | 1 | 7 | 16,351,581 | 255.982 MiB |
| Physically reorganised | 1 | 1 | 15 | 16,351,581 | 258.676 MiB |

Adding the app version column and category partition field preserved the existing three files, stored size and original snapshot.

Replacing August demonstrated that the original and evolved partition specifications could coexist.

Removing a category and replacing a month with an empty dataset removed stale records without changing the remaining months.

| Query / stage | Before | After | Change |
|---|---:|---:|---|
| Records | 16,351,581 | 16,351,581 | 0 |
| Active data files | 3 | 15 | 12 more |
| Stored size | 255.159 MiB | 258.676 MiB | 3.517 MiB more |
| Average file size | 85.053 MiB | 17.245 MiB | 67.808 MiB smaller |
| 90 days, all categories | 1.571s | 0.883s | 43.78% faster |
| 90 days, Phones | 1.023s | 0.488s | 52.30% faster |
| One day, Phones | 0.420s | 0.195s | 53.47% faster |

The median durations across the three layouts were as follows.

| Query | Monthly | Metadata only | Physical rewrite |
|---|---:|---:|---:|
| 90 days, all categories | 1.571s | 1.314s | 0.883s |
| 90 days, Phones | 1.023s | 0.952s | 0.488s |
| One day, Phones | 0.420s | 0.381s | 0.195s |

An earlier execution recorded the following median query input measurements.

| Query | Monthly input bytes | Metadata-only input bytes | Rewritten input bytes |
|---|---:|---:|---:|
| 90 days, all categories | 233,904 | 233,904 | 1,151,810 |
| 90 days, Phones | 233,904 | 233,904 | 234,614 |
| One day, Phones | 78,330 | 78,330 | 78,286 |

The metadata-only change left measured input unchanged.

The physical rewrite increased reported input for the all-category query by approximately 4.92 times. The Phones queries read similar amounts across layouts.

The latest execution demonstrated faster queries following physical reorganisation. The earlier input measurements indicate that lower input volume alone cannot explain the improvement.

The final experimental records matched the source. The original historical snapshot remained readable.

All nine protected historical tags, live snapshots and live metadata remained unchanged during the experiment.

I retained business-month partitioning in the historical tables because it supports monthly replacement and produces fewer files. Adwoa can filter by business month, date and category.

### Finance corrections and time travel

The historical corrected order table contained `finance_reason` from its first recorded schema.

The historical verification compared corrected order lines against the applied Finance instructions.

| Verification | Result |
|---|---:|
| Finance instructions received | 1,891 |
| Applied instructions | 1,884 |
| Duplicate instructions | 2 |
| Unmatched instructions | 5 |
| Corrected order lines | 1,884 |
| Missing reasons | 0 |
| Blank reasons | 0 |
| Unexpected reasons | 0 |
| Differences between applied corrections and corrected lines | 0 |

All 1,884 corrected lines contained reasons and discount amounts matching the corresponding applied instructions.

The historical handover records the following financial comparison.

| Query / stage | Before | After | Change |
|---|---:|---:|---:|
| All corrected lines | GHS 1,390,310.15 | GHS 1,042,727.64 | −GHS 347,582.51 |
| Non-cancelled historical sales | GHS 6,008,362,151.75 | GHS 6,008,025,112.19 | −GHS 337,039.56 |
| Promotion FS2603A | GHS 2,731,858.69 | GHS 2,394,819.13 | −GHS 337,039.56 |

The difference between the adjustment across all corrected lines and reported sales arises from excluding cancelled lines.

Finance's corrections reduced reported sales for FS2603A by 12.34%. It was the only promotion whose in-window sales changed across the 74 promotions.

The original order-line versions and corrected order state remain available through the protected historical references. Job 19 provides a repeatable comparison using those versions.

### Compression and file size

I compared Snappy and Zstandard using the same 16,351,581 experimental records, monthly partitioning, hash distribution and a 128 MiB target output file size.

Both experimental datasets passed record comparison.

| Query / stage | Before | After | Change |
|---|---:|---:|---|
| Compression | Snappy | Zstandard | Codec changed |
| Records | 16,351,581 | 16,351,581 | 0 |
| Active data files | 5 | 4 | One fewer |
| Stored bytes | 380,393,836 | 272,776,249 | 107,617,587 fewer |
| Average file size | 72.554 MiB | 65.035 MiB | 7.519 MiB smaller |
| Total storage | 362.772 MiB | 260.140 MiB | 28.29% less |
| Write duration | 68.813s | 60.218s | 12.49% faster |

Zstandard saved approximately 102.632 MiB and completed the experimental write 8.595 seconds sooner.

I subsequently measured query durations and input bytes against the retained compression tables using identical queries.

#### Compression query runtime

| Query | Snappy median | Zstandard median | Reduction |
|---|---:|---:|---:|
| 90 days, all categories | 1.417s | 1.149s | 18.91% |
| 90 days, Phones | 0.837s | 0.699s | 16.49% |
| One day, Phones | 0.309s | 0.259s | 16.18% |

| Query | Snappy worst | Zstandard worst |
|---|---:|---:|
| 90 days, all categories | 1.496s | 1.254s |
| 90 days, Phones | 0.932s | 0.746s |
| One day, Phones | 0.316s | 0.315s |

#### Compression query input

| Query | Snappy input bytes | Zstandard input bytes | Reduction |
|---|---:|---:|---:|
| 90 days, all categories | 391,064 | 312,586 | 20.07% |
| 90 days, Phones | 731,032 | 587,018 | 19.70% |
| One day, Phones | 291,616 | 291,522 | 0.03% |

Both compression layouts returned identical results across the measured queries.

The all-category query returned 450 grouped results, the 90-day Phones query returned 90 and the one-day Phones query returned one.

Zstandard reduced storage and recorded lower median durations across all three retained-table comparisons. The one-day query read almost identical amounts under both configurations.

The file counts differed between layouts, so the measurements reflect the combined effects of compression and file organisation.

I favour Zstandard for event storage. The 128 MiB target output file size belongs to the controlled compression experiment. The production writer retains the existing table properties.

### Small files and compaction

The promotion report contained 74 records spread across 63 active files before compaction.

I compared the retained snapshots using the same ordered promotion query. Both snapshots returned identical results.

| Query / stage | Before | After | Change |
|---|---:|---:|---|
| Active data files | 63 | 1 | 98.41% fewer |
| Active data-file size | 531,450 bytes | 17,976 bytes | 96.62% smaller |
| Promotion rows | 74 | 74 | All rows preserved |
| Median query duration | 0.431s | 0.106s | 75.41% faster |
| Worst query duration | 0.745s | 0.115s | 84.56% faster |
| Median query input | 420,168 bytes | 6,460 bytes | 98.46% lower |

The individual measured query durations were as follows.

| Run | Before compaction | After compaction |
|---|---:|---:|
| 1 | 0.745s | 0.115s |
| 2 | 0.431s | 0.099s |
| 3 | 0.312s | 0.106s |

Compaction reduced the median query duration by approximately 0.325 seconds and the median reported input by 413,708 bytes.

The result supports periodic compaction of frequently rewritten small tables. The absolute time saving for this report is modest, so maintenance should depend on fragmentation and query frequency.

The older snapshot still references its original files. Reducing active file size therefore does not immediately release the equivalent disk space.

### Snapshot expiry and orphan cleanup

| Query / stage | Before | After | Change |
|---|---:|---:|---|
| Experimental snapshot expiry | 3 snapshots | 2 snapshots | 956 data bytes reclaimed in 10.515s |
| Experimental orphan cleanup | 1 confirmed orphan | 0 remaining | 940 bytes reclaimed in 2.900s |

The maintenance experiment removed an unprotected intermediate snapshot and a confirmed orphan file from disposable experimental tables.

The tagged original and current versions remained readable and matched their expected contents.

### Historical protection during measurement

The retained-layout diagnostic completed both the compaction and compression comparisons successfully.

| Check | Result |
|---|---|
| Promotion report equivalence | Passed |
| Compression query equivalence | Passed |
| Historical tags verified | 9 |
| Live historical snapshots unchanged | Passed |
| Experimental compression snapshots unchanged | Passed |

These measurements preserved the historical references required by Module 5B.

## Caveats

- **Rebuild consistency.** The optimised rebuild completed within 20 minutes on 18 December. A subsequent execution exceeded the target. More observations are needed before promising consistent completion within the deadline.
- **Monthly headroom.** August finished one second inside the target. The recorded monthly measurements exclude external submission overhead and separate manifest preparation.
- **Capacity.** The triple-volume measurement covered the analyst report. Full rebuilding and monthly replacement were measured at current volume.
- **Resource allocation.** Spark received twice the CPU allocation and three times the container memory of Pandas. The comparison reflects the supplied operating environments.
- **Measurement variability.** The available samples support observed comparisons but are insufficient for reliable p95 estimates.
- **Cache state.** The operating system may retain previously accessed files between executions.
- **Partition coverage.** The evolution experiment covered three months. The partition input-byte measurements and latest query timings came from separate executions.
- **Interpretation.** Stored file size, container memory, Spark input counters and physical disk traffic measure different aspects of performance.