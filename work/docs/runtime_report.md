# Batch runtime and performance report

## Target

Kloud Kart requires a historical processing solution that can:

- Rebuild two years of historical data in under 20 minutes.
- Replace one business month in under three minutes without changing other months.
- Calculate promotion performance at current and triple data volume.
- Support reporting by day and product category.

The optimised historical rebuild completed in **18 minutes 13.470 seconds**. All three monthly replacements completed within three minutes.

The Spark promotion report completed at both current and triple volume. Compaction reduced median query duration by 75.41% and reported input bytes by 98.46%. Zstandard reduced storage by 28.29% compared with Snappy.

I recommend retaining the existing local environment, monthly partitioning and Zstandard compression.

## Method

### Hardware / container spec

I used the supplied Docker environment on Windows with WSL2, cohort `cohort_1`, covering 1 October 2024 through 30 September 2026.

| Resource | Pandas | Spark |
|---|---:|---:|
| CPU limit | 2 | 4 |
| Memory limit | 2 GiB | 6 GiB |
| Swap allowance | 0 | 0 |
| Driver memory | Not applicable | 4 GiB |
| Execution | Single Python process | Spark 4.1.2, local mode |

The historical tables use Apache Iceberg 1.11.0.

The starting Spark configuration used 200 shuffle partitions, Adaptive Query Execution enabled and a maximum input partition size of 128 MiB.

### What was timed, from which event to which event

| Workload | Start | End |
|---|---|---|
| Pandas report | Process launch | Completion or termination |
| Spark analyst report | Spark session ready | Report written |
| Full historical rebuild | Before Spark submission | Application process exit |
| Monthly replacement | Monthly job entry | Terminal status after write verification |
| Layout queries | Query execution | Aggregate results returned |
| Compression | Experimental table write begins | Write completes |
| Maintenance | Maintenance operation begins | Operation completes |

The full rebuild included application startup, source reading, transformations, reconciliation, Iceberg writes, read-back validation and shutdown.

Monthly measurements included applied replacements. Preparing the source-file manifest took 86.9 seconds separately.

I recorded peak container memory and checked the out-of-memory kill counter during the Pandas benchmarks.

For layout comparisons, I measured stored file sizes separately from query input bytes. I obtained input counters from newly completed Spark stages associated with each measured query. Skipped stages and previously completed stages were excluded.

### Intermediate data persistence

Spark evaluates transformations lazily. Reusing an expensive calculation across multiple actions can cause repeated processing.

I persisted selected intermediate datasets according to their size and subsequent use.

| Intermediate dataset | Storage level | Purpose |
|---|---|---|
| Normalised clickstream events | DISK_ONLY | Reduce memory pressure across more than 107 million events |
| Order history | MEMORY_AND_DISK | Reuse order versions during validation and publication |
| Current and corrected orders | MEMORY_AND_DISK | Support Finance corrections and promotion calculations |
| Finance correction audit | MEMORY_AND_DISK | Reuse correction outcomes during reconciliation |
| Reconciliation counts | MEMORY_AND_DISK | Support validation and publication |
| Source exceptions | DISK_ONLY | Limit additional memory pressure |
| Promotion performance | MEMORY_AND_DISK | Support comparison, validation and publication |

`DISK_ONLY` stores persisted partitions on local disk. `MEMORY_AND_DISK` uses available memory and stores remaining partitions on disk.

### Cache lifecycle

Jobs 04 and 05 manage persisted DataFrames throughout processing.

1. Persist intermediate datasets required by multiple operations.
2. Materialise the required partitions through a Spark action.
3. Reuse the results during validation, reconciliation and publication.
4. Complete the required writes and read-back checks.
5. Release tracked DataFrames using `unpersist(blocking=True)`.
6. Stop the Spark session.

Cleanup runs inside a `finally` block following successful execution and handled failures.

Using `blocking=True` makes Spark wait until the persisted blocks have been removed before continuing. This helps control resource usage within the 6 GiB container limit.

The evolution experiments also release persisted intermediate datasets after use.

Timed layout queries execute independently so that cached query results do not distort the storage comparison.

### Runs, warm or cold, and which figure is reported

| Measurement | Runs | Reported figure |
|---|---:|---|
| Original full rebuild | 2 | Median and worst |
| Optimised full rebuild | 1 | Observed duration |
| Monthly replacement | 1 per month | Observed duration |
| Pandas benchmark | 1 per scale | Completion or failure time |
| Spark analyst benchmark | 1 per scale | Workload and total duration |
| Partition layout queries | 1 warm-up and 3 measured | Median and worst |
| Compression queries | 1 warm-up and 3 measured | Median and worst |
| Compaction queries | 1 warm-up and 3 measured | Median and worst |

The warm rebuild reused the existing trial warehouse. I did not clear the operating system's filesystem cache between runs.

I alternated execution order during the compression and compaction comparisons.

The available samples were too small to estimate p95 reliably.

### How to reproduce

Run the following commands from the project root using PowerShell, Docker and the matching cohort exports.

```powershell
docker compose up -d spark

$jobs = '/home/jovyan/work/jobs'
$runner = "$jobs/run_pipeline.py"
```

#### Historical rebuild

Run the rebuild in the isolated trial warehouse.

```powershell
docker compose run --rm spark python `
    $runner full --label trial
```

Repeat against the existing trial warehouse for a warm measurement.

```powershell
docker compose run --rm spark python `
    $runner full --label warm
```

The pipeline runner invokes `spark-submit` internally. Omitting `--live` keeps these measurements separate from the protected Module 5B historical warehouse.

#### Monthly replacement

Prepare the source-file manifest.

```powershell
docker compose run --rm spark python `
    $runner manifest
```

Preview and apply each selected month in the trial warehouse.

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

Use the terminal job duration for the monthly measurement.

#### Historical equivalence

Use the original verification captured before monthly replacement and the matching protected historical baseline.

```powershell
$before = Read-Host 'Historical verification filename'

docker compose exec spark spark-submit `
    /home/jovyan/work/diagnostics/verify_monthly_equivalence.py `
    --before $before
```

The diagnostic compares six monthly tables across three business months while preserving duplicate counts.

#### Benchmark datasets

| Dataset | Scale |
|---|---:|
| dev | 0.020× |
| benchmark_0025 | 0.025× |
| benchmark_0035 | 0.035× |
| benchmark_005 | 0.050× |
| history | 1× |
| history_3x | 3× |

The supplied generator accepts scales up to 2×. The separate triple-volume generator extends the permitted scale.

Generate the triple-volume dataset only when it is absent.

```powershell
docker compose run --rm `
    --volume "${PWD}/generate_history_3x.py:/tmp/generate_history_3x.py:ro" `
    spark python /tmp/generate_history_3x.py `
    --cohort cohort_1 `
    --scale 3 `
    --out /home/jovyan/data/history_3x
```

#### Pandas capacity benchmark

```powershell
foreach ($dataset in 'dev','benchmark_0025','benchmark_0035','benchmark_005','history','history_3x') {

    docker compose --profile baseline run --rm pandas `
        "$jobs/14_benchmark_pandas.py" `
        --dataset $dataset

    Write-Host "$dataset exit code $LASTEXITCODE"
}
```

Record elapsed time, peak memory and termination reason for each scale.

#### Spark analyst benchmark

Check the equivalent calculation against the successful 0.025× Pandas report.

```powershell
$reference = Read-Host 'Container path to the 0.025x Pandas CSV'

docker compose run --rm spark spark-submit `
    "$jobs/15_benchmark_spark.py" `
    --dataset benchmark_0025 `
    --validate-counts `
    --reference $reference
```

Measure the current and triple-volume reports.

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

#### Spark configuration comparison

Use the same full-volume reference report across the four configurations.

```powershell
$reference = Read-Host 'Container path to the 1x Spark reference CSV'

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

#### Iceberg inspection and experiments

The following commands require the existing historical warehouse and matching protected baseline.

Inspect historical schemas, partition specifications, Finance corrections and protected tags.

```powershell
docker compose exec spark spark-submit `
    "$jobs/13_evolve_curated_tables.py" `
    --inspect
```

Measure schema and partition evolution using an isolated experimental table.

```powershell
docker compose exec spark spark-submit `
    "$jobs/13_evolve_curated_tables.py" `
    --experiment
```

Compare compression configurations.

```powershell
docker compose exec spark spark-submit `
    "$jobs/16_benchmark_compression.py"
```

Demonstrate maintenance using disposable experimental tables.

```powershell
docker compose exec spark spark-submit `
    "$jobs/17_demonstrate_maintenance.py"
```

#### Compaction and compression read measurements

Use the successful compaction record and the matching pair of retained compression tables.

```powershell
$maintenance = Read-Host 'Successful compaction evidence filename'
$pair = Read-Host 'Compression experiment pair identifier'

docker compose exec spark spark-submit `
    /home/jovyan/work/diagnostics/measure_layout_reads.py `
    --maintenance-evidence $maintenance `
    --pair $pair
```

The diagnostic compares equivalent query results, measures runtime and input bytes, and verifies that the protected historical references remain unchanged.

## Results

### Historical processing

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---:|---:|---:|---:|---|
| Full rebuild before optimisation | 2 | 20m 28.577s | — | 20m 34.170s | No |
| Optimised full rebuild | 1 | 18m 13.470s | — | 18m 13.470s | Yes |
| March 2025 replacement | 1 | 160.7s | — | 160.7s | Yes |
| August 2026 replacement | 1 | 179.0s | — | 179.0s | Yes |
| November 2024 replacement | 1 | 135.2s | — | 135.2s | Yes |
| All three replacements | 3 | 160.7s | — | 179.0s | Yes |

The optimised rebuild finished 106.530 seconds inside the 20-minute limit.

The corresponding application durations were 1,217.1 seconds and 1,230.1 seconds before optimisation and 1,089.9 seconds afterwards.

The broader runner measurements include submission and process exit. Both timing methods produced the same pass or fail result.

### Historical output verification

All nine curated tables matched their expected row counts.

| Curated table | Rows |
|---|---:|
| Shopper events | 107,493,310 |
| Original order-line exports | 5,310,290 |
| Current corrected order lines | 5,089,479 |
| Finance correction audit | 1,891 |
| Products | 1,200 |
| Promotions | 74 |
| Source reconciliation counts | 56 |
| Source exceptions | 430,078 |
| Promotion performance | 74 |

All 113,236,843 source records were accounted for across the transactional and reference datasets.

### Monthly replacement correctness

| Business month | Tables compared | Missing or changed rows | Additional or changed rows | Result |
|---|---:|---:|---:|---|
| March 2025 | 6 | 0 | 0 | Passed |
| August 2026 | 6 | 0 | 0 | Passed |
| November 2024 | 6 | 0 | 0 | Passed |
| **Total** | **18** | **0** | **0** | **Passed** |

All 18 monthly comparisons matched the full rebuild.

The product, promotion and promotion-performance snapshot references remained unchanged between the compared historical states.

The three previews took 129.0 seconds, 171.0 seconds and 121.0 seconds respectively.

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

At 0.035×, the process reached the available memory limit during clickstream processing.

The supplied analyst script retains individual DataFrames before combining them. The decoded datasets and combined result can occupy memory simultaneously.

The measured capacity boundary lies between 0.025× and 0.035× under the assigned resources.

### Spark analyst report

| Scale | Workload | Total elapsed | Peak memory | Result |
|---|---:|---:|---:|---|
| 0.025× | 68.632s | 83.388s | 1,841.91 MiB | 74 rows, zero differences from Pandas |
| 1× | 79.205s | 84.540s | 3,555.75 MiB | 74 rows |
| 3× | 127.365s | 135.652s | 2,874.75 MiB | 74 rows |

Pandas completed the smaller shared dataset faster.

Spark completed both the full and triple-volume reports within its assigned resources.

Tripling the generated data volume increased the measured Spark workload duration by approximately 60.8%.

### Spark UI observations

| Completed-stage measure | 1× | 3× |
|---|---:|---:|
| Stages | 12 | 13 |
| Tasks | 9,522 | 9,645 |
| Input reported by Spark | 189.50 MiB | 414.46 MiB |
| Shuffle read / write | 2.97 / 2.96 MiB | 7.94 / 7.93 MiB |
| Memory / disk spill | 0 / 0 MiB | 0 / 0 MiB |
| Cumulative task garbage collection | 4.425s | 9.566s |

The triple-volume analyst report completed all jobs and stages. Shuffle movement remained below 8 MiB in each direction, with no recorded spill.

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

At full volume, the largest clickstream task read 5,315,467 records against a median of 43,059.

At triple volume, the largest task read 6,297,434 records against a median of 131,103.

The clickstream stages showed substantially more uneven input distribution than the order stages.

![Current-volume clickstream task distribution](../evidence/spark-ui/spark_1x_clickstream_task_metrics.png)

![Triple-volume clickstream task distribution](../evidence/spark-ui/spark_3x_clickstream_task_metrics.png)

## Before / after

### Spark configuration tuning

The tuning control used 200 shuffle partitions, Adaptive Query Execution enabled and 128 MiB input partitions.

All four configurations matched the same 74-row reference report.

| Query / stage | Before | After | Change |
|---|---:|---:|---:|
| Shuffle partitions, 200 to 32 | 150.934s | 161.237s | 10.303s slower |
| Adaptive execution, enabled to disabled | 150.934s | 174.397s | 23.463s slower |
| Maximum input partition size, 128 to 64 MiB | 150.934s | 161.387s | 10.453s slower |
| Adaptive execution disabled, completed tasks | 9,522 | 10,188 | 666 more |
| Adaptive execution disabled, shuffle read | 2.956 MiB | 5.003 MiB | 2.047 MiB more |
| Adaptive execution disabled, shuffle write | 2.949 MiB | 3.955 MiB | 1.006 MiB more |
| Smaller input partitions, scan tasks | 303 | 611 | 308 more |
| Smaller input partitions, median event task | 366 ms | 199 ms | 167 ms shorter |
| Smaller input partitions, slowest event task | 9,064 ms | 5,573 ms | 3,491 ms shorter |

Reducing input partition size shortened individual tasks but more than doubled the number of scan tasks. Overall processing took longer.

I retained 200 shuffle partitions, Adaptive Query Execution and the 128 MiB maximum input partition size.

The earlier 79.205-second analyst workload used a different launch path and session. I used the corresponding tuning control for these comparisons.

### Full rebuild optimisation

The first two guarded rebuilds took 1,222.983 seconds and 1,234.170 seconds.

I compared the optimised run with the second rebuild because both wrote into an existing trial warehouse.

| Query / stage | Before | After | Change |
|---|---:|---:|---:|
| Source reading | 50.5s | 42.4s | 8.1s faster |
| Clickstream processing | 610.1s | 513.4s | 96.7s faster |
| Resend verification | About 114.6s | About 70.3s | 44.3s faster |
| Orders and Finance | 83.7s | 90.3s | 6.6s slower |
| Reconciliation | 45.6s | 48.0s | 2.4s slower |
| Promotion performance | 67.2s | 56.5s | 10.7s faster |
| Iceberg writes | 361.9s | 327.8s | 34.1s faster |
| **End-to-end rebuild** | **1,234.170s** | **1,093.470s** | **140.700s faster, 11.4%** |

The optimised implementation requested a broadcast of distinct resend identifiers when the population was between one and 500,000.

The measured run contained 429,495 resend identifiers. Each matched an original event, with zero differences across the 11 compared fields.

Resend verification is included in clickstream processing. Counting both savings separately would overstate the improvement.

Source reading and writing durations also changed between runs. The individual contribution of the broadcast hint was not isolated.

### Schema and partition evolution

I tested 16,351,581 shopper events covering July, August and September 2026 in a separate experimental Iceberg table.

| Table state | Schema ID | Partition specification ID | Files | Records | Stored size |
|---|---:|---:|---:|---:|---:|
| Original monthly layout | 0 | 0 | 3 | 16,351,581 | 255.159 MiB |
| Schema evolved | 1 | 0 | 3 | 16,351,581 | 255.159 MiB |
| Category partition added | 1 | 1 | 3 | 16,351,581 | 255.159 MiB |
| August replaced | 1 | 1 | 7 | 16,351,581 | 255.982 MiB |
| Physically reorganised | 1 | 1 | 15 | 16,351,581 | 258.676 MiB |

Adding the app version column and category partition field preserved the existing three files, stored size and original snapshot.

Replacing August demonstrated that the original and evolved partition specifications could coexist.

Removing a category and replacing a month with an empty dataset removed stale records without changing the remaining months.

| Query / stage | Before | After | Change |
|---|---:|---:|---:|
| Historical records | 16,351,581 | 16,351,581 | 0 |
| Active data files | 3 | 15 | 12 more |
| Stored size | 255.159 MiB | 258.676 MiB | 3.517 MiB more |
| Average file size | 85.053 MiB | 17.245 MiB | Smaller files |
| 90 days, all categories | 1.571s | 0.883s | 43.78% faster |
| 90 days, Phones | 1.023s | 0.488s | 52.30% faster |
| One day, Phones | 0.420s | 0.195s | 53.47% faster |

The median runtime across the three layouts was:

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

The metadata change left measured input unchanged. The physical rewrite increased reported input for the all-category query by approximately 4.92 times. The Phones queries read similar amounts across layouts.

The latest execution showed faster queries following physical reorganisation. The earlier input measurements indicate that lower input volume alone cannot explain the improvement.

Reorganisation increased the file count fivefold and storage by approximately 1.38%.

The final records matched the source, and the original historical snapshot remained readable.

All nine protected historical tags, live snapshots and live metadata remained unchanged during the experiment.

I retained monthly partitioning because it supports the existing business-month replacement process and produces fewer files. Adwoa can filter by business month, date and category. Module 5B can continue reading the protected historical references without a partition migration.

I would reconsider category partitioning if repeated measurements across a longer period confirm that the reporting benefit justifies the additional files and maintenance.

### Finance correction verification

The historical corrected order table contained `finance_reason` from its first recorded schema.

I compared corrected order lines against the applied Finance instructions.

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

The original order versions remain available for historical comparison.

### Compression and file size

I compared Snappy and Zstandard using the same 16,351,581 experimental records, hash distribution and a 128 MiB target output file size.

Both experimental datasets passed record comparison.

| Query / stage | Snappy | Zstandard | Change |
|---|---:|---:|---:|
| Records | 16,351,581 | 16,351,581 | 0 |
| Active data files | 5 | 4 | One fewer |
| Stored bytes | 380,393,836 | 272,776,249 | 107,617,587 fewer |
| Average file size | 72.554 MiB | 65.035 MiB | 7.519 MiB smaller |
| Total storage | 362.772 MiB | 260.140 MiB | 28.29% less |
| Write duration | 68.813s | 60.218s | 12.49% faster |

Zstandard saved 102.632 MiB and completed the experimental write 8.595 seconds sooner.

I subsequently measured query duration and input bytes against the retained compression tables using identical queries.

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

Both compression layouts returned identical results across all measured queries.

The all-category query returned 450 grouped results, the 90-day Phones query returned 90 and the one-day Phones query returned one.

Zstandard reduced storage and recorded lower median durations across the three retained-table comparisons. The one-day query read almost identical amounts under both configurations.

The number of files also differed between layouts, so the measurements reflect the combined effects of compression and file organisation.

I retained Zstandard for the historical event table. Its recorded table properties confirm the compression configuration.

The 128 MiB output target describes the controlled compression experiment. The production writer retains the existing table properties.

### Small files and compaction

The promotion report contained 74 records spread across 63 active files before compaction.

I compared the retained snapshots using the same ordered promotion query. Both snapshots returned identical results.

| Query / stage | Before | After | Change |
|---|---:|---:|---:|
| Active data files | 63 | 1 | 98.41% fewer |
| Active data-file size | 531,450 bytes | 17,976 bytes | 96.62% smaller |
| Promotion rows | 74 | 74 | All rows preserved |
| Median query duration | 0.431s | 0.106s | 75.41% faster |
| Worst query duration | 0.745s | 0.115s | 84.56% faster |
| Median query input | 420,168 bytes | 6,460 bytes | 98.46% lower |

The individual measured query durations were:

| Run | Before compaction | After compaction |
|---|---:|---:|
| 1 | 0.745s | 0.115s |
| 2 | 0.431s | 0.099s |
| 3 | 0.312s | 0.106s |

Compaction reduced the median query duration by 0.325 seconds and the median reported input by 413,708 bytes.

The result supports periodic compaction of frequently rewritten small tables. The absolute time saving on this individual report is modest, so maintenance should depend on fragmentation and query frequency.

The older snapshot still references its original files. The reduction in active file size therefore does not represent immediately reclaimed disk space.

### Snapshot expiry and orphan cleanup

| Query / stage | Before | After | Change |
|---|---:|---:|---|
| Experimental snapshot expiry | 3 snapshots | 2 snapshots | 956 data bytes reclaimed in 10.515s |
| Experimental orphan cleanup | 1 confirmed orphan | 0 remaining | 940 bytes reclaimed in 2.900s |

The maintenance experiment removed an unprotected intermediate snapshot and a confirmed orphan file from disposable experimental tables.

The tagged original and current versions remained readable and matched their expected contents.

### Historical protection during measurement

The retained layout diagnostic completed both the compaction and compression comparisons successfully.

| Check | Result |
|---|---|
| Promotion report equivalence | Passed |
| Compression query equivalence | Passed |
| Historical tags verified | 9 |
| Live historical snapshots unchanged | Passed |
| Experimental compression snapshots unchanged | Passed |

The measurements preserved the historical references required by Module 5B.

## Caveats

- **Capacity.** The triple-volume measurement covered the analyst report. The full historical rebuild and monthly replacements were measured at current volume.
- **Resource allocation.** Spark received twice the CPU allocation and three times the container memory of Pandas. The comparison reflects the supplied operating environments.
- **Monthly headroom.** August completed one second inside the target. A larger month or additional correction activity may require more processing time.
- **Manifest preparation.** The separate 86.9-second preparation cost applies when the source-file inventory needs rebuilding.
- **Measurement variability.** The optimised rebuild has one successful observation. Repeated scheduling measurements would provide a stronger estimate of runtime variability.
- **Cache state.** The operating system may retain previously accessed files between executions.
- **Partition coverage.** The layout experiment covered three months. The partition input-byte measurements and latest query timings came from separate executions.
- **Interpretation.** Active file size, container memory, Spark input counters and physical disk traffic measure different aspects of performance.