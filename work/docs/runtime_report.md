# Batch runtime and performance report

## Target

Rebuild Kloud Kart’s two-year curated history in **under 20 minutes** and replace one business month in **under 3 minutes** without changing other months. Determine whether the analyst’s promotion report can run locally at today’s volume and at approximately three times that volume.

**The optimised rebuild finished in 18m 13.470s.** All three monthly replacements finished within the limit. August 2026 took 179.0 seconds, leaving one second to spare. The local Spark report completed at both volumes. I would keep the current local setup and measure the full pipeline at triple volume before committing to a cluster.

## Method

### Hardware / container spec

I used the supplied local Docker environment on Windows with WSL2, cohort `cohort_1` and the history from 1 October 2024 through 30 September 2026. I checked the CPU, memory and swap limits inside the containers.

| Resource | Pandas | Spark |
|---|---:|---:|
| CPU limit | 2 | 4 |
| Container memory limit | 2,048 MiB | 6,144 MiB |
| Swap allowance | 0 | 0 |
| Execution | Single Python process for the report | Spark 4.1.2 in local mode |
| Driver memory | — | 4 GiB within the container limit |

The starting Spark settings were 200 shuffle partitions, Adaptive Query Execution (AQE) enabled and a 128 MiB maximum input partition size. The curated tables use Apache Iceberg 1.11.0.

### What was timed, from which event to which event

- **Pandas.** I timed the unchanged analyst script from process launch until exit or termination. I measured peak container memory and checked the out-of-memory kill counter. A failed run’s duration is time to failure.
- **Spark analyst report.** The workload timer ran from session readiness through source checks, reading, transformations, aggregation, collection and report writing. Total elapsed time also included session setup, any requested comparison and shutdown. I reproduced the analyst’s calculation for this comparison. The curated pipeline separately resolves resends, order versions, Finance corrections and comparable ordinary days.
- **Full rebuild.** The runner started its clock inside the container before Spark submission and stopped after the submitted process exited. This includes startup, transformations, validation, writes, readbacks and shutdown. Docker container creation and data generation are outside the timer. I used the isolated trial warehouse.
- **Monthly replacement.** I measured the logged job duration from entry to the terminal status, including the applied writes and verification. A dry run previews the change. Only applied runs count towards the three-minute target. Preparing the source manifest took 86.9 seconds separately.
- **Layout queries.** I timed each query through result collection. I compared the same date and category filters across layouts and checked the results. For each run I summed input bytes across its completed Spark stages, then took the median across runs. These counters measure input reported by Spark. File sizes measure storage.

### Intermediate data persistence and cache management

The full rebuild and monthly reprocessing jobs reuse several intermediate datasets during validation, reconciliation, aggregation and publication.

Spark evaluates transformations lazily. Without persistence, separate actions against the same intermediate dataset can cause Spark to repeat earlier transformations, including reading source files, resolving duplicate records and calculating corrected orders.

I used explicit persistence for intermediate datasets that are needed more than once. The storage level depends on the size of the dataset and the available container memory.

| Intermediate dataset | Storage level | Reason |
|---|---|---|
| Normalised clickstream events | DISK_ONLY | The historical clickstream contains more than 107 million records. Keeping the entire intermediate dataset in memory would place unnecessary pressure on the driver. |
| Order history | MEMORY_AND_DISK | The same order versions support validation, correction processing and publication. |
| Current and corrected orders | MEMORY_AND_DISK | Reused when applying Finance corrections, calculating revenue and producing promotion results. |
| Finance correction audit | MEMORY_AND_DISK | Reused during reconciliation and publication. |
| Source reconciliation counts | MEMORY_AND_DISK | Reused during validation and publication. |
| Source exceptions | DISK_ONLY | Keeps exception processing from competing unnecessarily with other operations for memory. |
| Promotion performance | MEMORY_AND_DISK | Reused during validation, comparison and publication. |

Calling `persist()` registers the intended storage level. Spark materialises the intermediate data when an action requires it. The pipeline uses actions such as counts and aggregations to calculate and validate the records before subsequent operations reuse them.

With `DISK_ONLY`, Spark stores the persisted partitions on local disk. With `MEMORY_AND_DISK`, Spark keeps partitions in memory where possible and uses local disk when sufficient memory is unavailable.

This allows the pipeline to trade additional local disk access for reduced recomputation and more controlled memory usage within the 6 GiB container limit.

#### Cache lifecycle

Both the full rebuild and monthly reprocessing jobs manage persisted DataFrames within the lifetime of the Spark application.

1. Register an intermediate DataFrame for persistence.
2. Materialise the required partitions through an action.
3. Reuse the persisted data during subsequent processing and validation.
4. Complete the required table writes and read-back checks.
5. Release each tracked DataFrame using `unpersist(blocking=True)`.
6. Stop the Spark session.

The cleanup runs inside a `finally` block so that it is attempted following successful execution and handled failures. Using `blocking=True` makes the application wait for Spark to remove the persisted blocks before proceeding with normal shutdown.

An abrupt process termination can prevent the cleanup block from running. Recovery therefore does not depend on cached data surviving a failed application.

The persisted intermediate data is temporary. Subsequent applications reconstruct their intermediate datasets from the retained source files and committed tables. Releasing the cache does not remove raw exports, curated records, Iceberg snapshots or protected historical versions.

The operating system may retain recently accessed files in its own filesystem cache after the Spark application exits. I did not explicitly clear that cache between benchmark runs. Consequently, separate application submissions do not guarantee identical cold-start conditions.

I did not isolate the runtime saved by persistence in a separate experiment. The reported pipeline durations include the combined effects of persistence, transformation logic, validation, publication and cleanup.

### Runs, warm or cold, and which figure is reported

I launched separate containers for the analyst benchmarks and pipeline submissions. I did not clear the host’s filesystem cache. The first rebuild was a trial and the second was labelled warm because it reused the warehouse. Neither label guarantees a particular cache state.

Each analyst configuration, individual month and optimised rebuild has one observation. For each layout and compression query I discarded one warm-up and report the median of three measured runs. I alternated codec order between measured runs. The monthly summary describes three different months. It does not estimate variability for one month. I leave p95 unreported because the samples are too small to estimate it reliably.

### How to reproduce

Run PowerShell from the project root with Docker running and the same cohort exports available. Use separate output directories for generated scales. Keep the original history unchanged.

The supplied generator accepts scales up to 2×. The separate project copy for 3× changes only the upper limit and its error message. Compose normally mounts the original generator. To reproduce the larger dataset on a fresh installation, mount the second script for this command only. Skip generation when the 3× exports already exist. Never clear an existing dataset to rerun a benchmark.

~~~powershell
docker compose run --rm --volume "${PWD}/generate_history_3x.py:/tmp/generate_history_3x.py:ro" spark python /tmp/generate_history_3x.py --cohort cohort_1 --scale 3 --out /home/jovyan/data/history_3x
~~~

~~~powershell
$jobs = '/home/jovyan/work/jobs'
docker compose --profile history up -d

# Compare the supplied report and its Spark equivalent.
foreach ($dataset in 'dev','benchmark_0025','benchmark_0035','benchmark_005','history','history_3x') {
    docker compose --profile baseline run --rm pandas "$jobs/14_benchmark_pandas.py" --dataset $dataset
    if ($dataset -in 'benchmark_0025','history','history_3x') {
        docker compose run --rm spark python "$jobs/15_benchmark_spark.py" --dataset $dataset
    }
}
~~~

The full Pandas sweep used generator scales 0.02, 0.025, 0.035, 0.05, 1 and 3. The corresponding dataset names were `dev`, `benchmark_0025`, `benchmark_0035`, `benchmark_005`, `history` and `history_3x`. For parity at 0.025×, pass `--validate-counts --reference` followed by the matching Pandas report’s container path to the Spark job.

Use the same 1× Spark report as the reference for all four tuning runs. Each row below changes one setting from the control.

~~~powershell
$reference = Read-Host 'Container path to the 1x Spark reference CSV'
foreach ($config in @('200 true 134217728','32 true 134217728','200 false 134217728','200 true 67108864')) {
    $shuffle, $aqe, $bytes = $config.Split(' ')
    docker compose run --rm spark spark-submit `
        --conf "spark.sql.shuffle.partitions=$shuffle" `
        --conf "spark.sql.adaptive.enabled=$aqe" `
        --conf "spark.sql.files.maxPartitionBytes=$bytes" `
        "$jobs/15_benchmark_spark.py" --dataset history --reference $reference
}
~~~

Use the optimised Job 04 for the final timing. The measured run mounted the trial implementation over Job 04 for that container. If the optimised version is already installed as Job 04, the commands use it directly when the trial file is absent. The following commands write only to the trial warehouse. Stop on a failed job and inspect its status before continuing.

~~~powershell
$runner = "$jobs/run_pipeline.py"
$trial = 'work/jobs/04_build_curated_tables_trial.py'
if (Test-Path -LiteralPath $trial -PathType Leaf) {
    docker compose run --rm --volume "${PWD}/${trial}:${jobs}/04_build_curated_tables.py:ro" spark python $runner full --label trial
} elseif (Select-String -Quiet -Path work/jobs/04_build_curated_tables.py -Pattern 'BROADCAST_ID_HINT') {
    docker compose run --rm spark python $runner full --label trial
} else {
    throw 'Optimised Job 04 is missing'
}
if ($LASTEXITCODE -ne 0) { throw 'Full rebuild failed' }
docker compose run --rm spark python $runner manifest
if ($LASTEXITCODE -ne 0) { throw 'Manifest preparation failed' }
foreach ($month in '2025-03','2026-08','2024-11') {
    docker compose run --rm spark python $runner month $month
    if ($LASTEXITCODE -ne 0) { throw 'Monthly preview failed' }
    if ((Read-Host "Review $month and type APPLY to replace this trial month") -ne 'APPLY') { break }
    docker compose run --rm spark python $runner month $month --apply
    if ($LASTEXITCODE -ne 0) { throw 'Monthly replacement failed' }
}
~~~

For the monthly comparison use the job’s terminal duration. The runner also prints a broader submission time. Run the following experiments separately with the protected history already available.

~~~powershell
docker compose run --rm spark python "$jobs/13_evolve_curated_tables.py" --experiment
docker compose run --rm spark python "$jobs/16_benchmark_compression.py"
docker compose run --rm spark python "$jobs/17_demonstrate_maintenance.py"
~~~

## Results

### Curated pipeline

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---:|---:|---:|---:|---|
| Full rebuild before optimisation | 2 | 20m 28.577s | — | 20m 34.170s | No, both exceeded 20 minutes |
| Full rebuild with resend ID hint | 1 | 18m 13.470s | — | 18m 13.470s | Yes, 106.530s to spare |
| March 2025 replacement | 1 | 160.7s | — | 160.7s | Yes |
| August 2026 replacement | 1 | 179.0s | — | 179.0s | Yes |
| November 2024 replacement | 1 | 135.2s | — | 135.2s | Yes |
| Across the three applied months | 3 | 160.7s | — | 179.0s | Yes, 3 of 3 |

The corresponding Job 04 durations were 1,217.1s and 1,230.1s before optimisation and 1,089.9s afterwards. These cover the application itself. The wider runner times above include submission and process exit. Both clocks give the same pass or fail result for each run.

All nine output tables matched their expected row counts. The rebuild produced 107,493,310 accepted events, 5,089,479 current order lines and 74 promotion results. All five transactional sources balanced independently.

The monthly previews took 129.0s, 171.0s and 121.0s respectively. I checked other months for unintended changes and compared the six monthly tables against the full rebuild in both directions. All 18 comparisons returned zero missing and zero additional rows. The product, promotion and promotion-performance snapshots stayed unchanged. These months had no Finance audit or exception rows, and the global promotion write was skipped each time.

### Where Pandas stopped

| Scale | Peak memory | Time to completion or failure | Result |
|---|---:|---:|---|
| 0.020× | 1,604.74 MiB | 37.956s | Completed |
| **0.025×** | **1,759.27 MiB** | **36.353s** | **Largest successful scale tested** |
| 0.035× | 2,048 MiB | 31.195s | Killed for memory exhaustion |
| 0.050× | 2,048 MiB | 35.443s | Killed for memory exhaustion |
| 1× | 2,048 MiB | 35.354s | Killed for memory exhaustion |
| 3× | 2,048 MiB | 11.781s | Killed for memory exhaustion |

At 0.025×, Pandas read 9,198 event files and 25 order files, loaded 2,701,380 events and 133,211 order lines, and wrote 74 results. At 0.035×, the event file count was still 9,198, but the process reached the memory ceiling before announcing the order read. The 1× run also stopped during the clickstream phase.

The script keeps each file’s DataFrame in a list, then concatenates the frames. Decoded columns, the individual frames and the combined result can coexist in memory. Compressed disk size therefore understates the working memory required. The logs locate the failure before the order read but cannot identify the exact allocation that failed. The 2,048 MiB peak is the enforced limit, not an estimate of the memory needed to finish.

### Local Spark analyst report

| Scale | Workload | Total elapsed | Peak memory | Outcome |
|---|---:|---:|---:|---|
| 0.025× | 68.632s | 83.388s | 1,841.91 MiB | 74 rows, no differences from Pandas |
| 1× | 79.205s | 84.540s | 3,555.75 MiB | 74 rows |
| 3× | 127.365s | 135.652s | 2,874.75 MiB | 74 rows |

Pandas finished first on the largest dataset both engines completed. At 1× and 3× only Spark completed under its assigned limits. The 3× Spark workload took 60.8% longer than the 1× workload. The smaller observed 3× peak does not establish a trend in memory demand.

### Spark UI and execution behaviour

| Completed-stage measure | 1× | 3× |
|---|---:|---:|
| Stages | 12 | 13 |
| Tasks | 9,522 | 9,645 |
| Input reported by Spark | 189.50 MiB | 414.46 MiB |
| Shuffle read / write | 2.97 / 2.96 MiB | 7.94 / 7.93 MiB |
| Memory / disk spill | 0 / 0 MiB | 0 / 0 MiB |
| Cumulative task garbage collection | 4.425s | 9.566s |

The 3× report completed its jobs and stages. The raw report moved under 8 MiB in each shuffle direction and recorded no spill. That explains why I examined input work and task duration before increasing shuffle parallelism. The curated rebuild performs additional joins and writes and has a different shuffle profile.

![Completed jobs for the triple-volume analyst report](../evidence/spark-ui/spark_3x_completed_jobs.png)

![Thirteen completed stages for the triple-volume report](../evidence/spark-ui/spark_3x_completed_stages.png)

[Open the full Spark SQL adaptive execution plan for the 3× run](../evidence/spark-ui/spark_3x_adaptive_execution_dag.svg)

| Stage | Tasks | Median task | Slowest task | Slowest / median | Median / maximum input records |
|---|---:|---:|---:|---:|---:|
| 1× clickstream, stage 4 | 303 | 159 ms | 6,108 ms | 38.42× | 43,059 / 5,315,467 |
| 3× clickstream, stage 6 | 332 | 420 ms | 5,342 ms | 12.72× | 131,103 / 6,297,434 |
| 1× orders, stage 5 | 9 | 1,370 ms | 2,127 ms | 1.55× | 425,898 / 1,096,036 |
| 3× orders, stage 5 | 10 | 3,599 ms | 4,388 ms | 1.22× | 1,274,591 / 2,935,401 |

At 1× the largest event task read 123.45 times the median record count. At 3× the ratio was 48.03. The order stages were more balanced. These distributions show uneven input work. They do not identify a particular product or category as the cause.

![Current-volume clickstream task duration and input distribution](../evidence/spark-ui/spark_1x_clickstream_task_metrics.png)

![Triple-volume clickstream task duration and input distribution](../evidence/spark-ui/spark_3x_clickstream_task_metrics.png)

## Before / after

### Analyst report tuning at 1×

I used the effective settings recorded by Spark. The control ran through `spark-submit` with 200 shuffle partitions, AQE enabled and 128 MiB input partitions. It took 150.934s. The earlier 79.205s volume test used a different launch path and ran in a different session. Using it as the tuning control would exaggerate the differences. All four tuning runs matched the same 74-row Spark reference.

| Query / stage | Before | After | Change |
|---|---:|---:|---:|
| Shuffle partitions, 200 to 32 | 150.934s | 161.237s | 10.303s slower |
| AQE, enabled to disabled | 150.934s | 174.397s | 23.463s slower |
| Maximum file partition size, 128 to 64 MiB | 150.934s | 161.387s | 10.453s slower |
| AQE enabled to disabled, completed tasks | 9,522 | 10,188 | 666 more |
| AQE enabled to disabled, shuffle read | 2.956 MiB | 5.003 MiB | 2.047 MiB more |
| AQE enabled to disabled, shuffle write | 2.949 MiB | 3.955 MiB | 1.006 MiB more |
| 128 to 64 MiB, event scan tasks | 303 | 611 | 308 more |
| 128 to 64 MiB, median event task | 366 ms | 199 ms | 167 ms shorter |
| 128 to 64 MiB, slowest event task | 9,064 ms | 5,573 ms | 3,491 ms shorter |

Reducing the input partition size shortened individual tasks but more than doubled the number of scan tasks. Both runs read 189.494 MiB across completed stages. The slowest-to-median ratio rose from 24.77× to 28.01×. The additional tasks did not improve overall runtime. I retained 128 MiB, 200 shuffle partitions and AQE.

### Full rebuild and resend verification

The first two guarded rebuilds took 1,222.983s and 1,234.170s. I compared the optimised run with the second run because both wrote into an existing trial warehouse.

| Query / stage | Before | After | Change |
|---|---:|---:|---:|
| Source reading | 50.5s | 42.4s | 8.1s faster |
| Clickstream processing | 610.1s | 513.4s | 96.7s faster |
| Resend verification within clickstream processing | About 114.6s | About 70.3s | About 44.3s faster |
| Orders and Finance | 83.7s | 90.3s | 6.6s slower |
| Reconciliation | 45.6s | 48.0s | 2.4s faster |
| Promotion performance | 67.2s | 56.5s | 10.7s faster |
| All Iceberg writes | 361.9s | 327.8s | 34.1s faster |
| **End-to-end rebuild** | **1,234.170s** | **1,093.470s** | **140.700s faster, 11.4%** |

The warm rebuild’s resend verification took about 114 seconds. The trial asked Spark to broadcast only distinct resend IDs when the existing count was between 1 and 500,000. Above that threshold, or when the count is unknown, Spark selects the strategy. The trial requested the hint for 429,495 resends. All matched one original each, with zero differences across 11 fields.

Resend verification is part of the clickstream total. Counting both as separate savings would overstate the improvement. Source reads and writes also changed between runs. The runtime log confirms the hint was requested. I did not verify the final physical join operator. The single optimised observation establishes a successful finish within the target. It cannot attribute all 140.700 seconds to the join hint.

### Monthly and category layouts

I used one populated experimental Iceberg table containing 16,351,581 events. I added a column and then added category to the monthly partition specification. The table identity, snapshot, three files and stored bytes stayed unchanged through both metadata changes. Replacing August alone then left 10,833,740 rows in two monthly files alongside 5,517,841 rows in five month-and-category files. The final physical rewrite covered only this experimental dataset and took 64.281s.

| Query / stage | Before | After | Change |
|---|---:|---:|---:|
| Monthly to physically rewritten layout, data files | 3 | 15 | 12 more |
| Average file size | 85.05 MiB | 17.25 MiB | Smaller files |
| Total size | 267,553,440 bytes | 271,241,127 bytes | 3,687,687 more bytes |
| 90 days, all categories | 2.902s | 1.631s | 43.81% faster |
| 90 days, Phones | 1.599s | 0.748s | 53.20% faster |
| One day, Phones | 0.486s | 0.332s | 31.80% faster |

| Query | Monthly input bytes | Metadata-only input bytes | Rewritten input bytes | Metadata-only median |
|---|---:|---:|---:|---:|
| 90 days, all categories | 233,904 | 233,904 | 1,151,810 | 2.654s |
| 90 days, Phones | 233,904 | 233,904 | 234,614 | 1.474s |
| One day, Phones | 78,330 | 78,330 | 78,286 | 0.434s |

The metadata change left the input counters unchanged. After the rewrite, the all-category query read about 4.92 times as many bytes, while the Phones queries read almost the same amount. The faster median queries therefore cannot be explained by lower measured input alone.

I retained monthly partitions in the live history. They match the unit of reprocessing and produced fewer files. Category partitioning merits reconsideration if Adwoa’s 90-day queries become the main workload and repeated tests on a broader history confirm the runtime benefit. All nine protected tags and live table snapshots remained unchanged during the experiment.

### Which changes reached the live tables

The existing corrected order table contained `finance_reason` from its first recorded schema. All 1,884 corrected lines had reasons that matched the audit, with no missing or blank reasons. The live event table retained its monthly partitions. Adwoa can group by day and category using the existing fields.

The experiment added `app_version` and a category partition field to a populated experimental table. It demonstrated metadata changes without rewriting existing files. It did not implement a later Finance column addition or a category partition change on the live tables.

### Compression

I compared the same 16,351,581 records using hash distribution and a 128 MiB target file size. Both written datasets passed record comparison. The target size guides file creation and does not guarantee the final compressed size.

| Query / stage | Before | After | Change |
|---|---:|---:|---:|
| Codec | Snappy | Zstandard | Same source records |
| Data files | 5 | 4 | One fewer |
| Average file size | 72.554 MiB | 65.035 MiB | 7.519 MiB smaller |
| Total storage | 362.772 MiB | 260.140 MiB | 28.29% less |
| Write time | 68.813s | 60.218s | 12.49% faster |
| 90 days, all categories | 3.032s | 2.203s | 27.34% faster |
| 90 days, Phones | 1.302s | 1.397s | 7.30% slower |
| One day, Phones | 0.447s | 0.452s | About 1% slower |

I favour Zstandard for its storage saving and faster broad scan in this trial. Snappy had slightly lower median times for both Phones queries. File counts also differed, so the comparison includes the effect of file layout.

### Small files and maintenance

| Query / stage | Before | After | Change |
|---|---:|---:|---:|
| Active promotion report files | 63 | 1 | 62 fewer files to open |
| Active data-file size | 531,450 bytes | 17,976 bytes | 513,474 fewer bytes |
| Promotion rows | 74 | 74 | Count preserved |
| Rehearsal snapshot expiry | 3 snapshots | 2 snapshots | 956 data bytes reclaimed in 10.515s |
| Rehearsal orphan cleanup | 1 confirmed orphan | 0 remaining | 940 bytes reclaimed in 2.900s |

Compaction combined the live report’s 63 small files into one while preserving the protected baseline tag. The old snapshot still references its files, so the active-file reduction cannot be counted as immediately freed disk space. In a separate disposable table, expiry removed the unprotected intermediate snapshot. The tagged original and current versions remained readable and matched their expected contents after both maintenance operations.

## Caveats

- **Capacity.** The local Spark report completed at triple volume. The full curated rebuild and monthly replacements were timed at today’s volume. The triple-volume report cannot establish that a triple-volume rebuild will meet the same deadline.
- **Comparison limits.** Spark had twice the CPUs and three times the memory of Pandas. The benchmark establishes what each supplied configuration completed. It does not establish that every single-machine alternative would fail within 2 GiB. Pandas completed at 0.025× and failed at 0.035×. The exact cutoff remains unknown.
- **Reliability.** Both unoptimised runner submissions missed the target. The optimised version passed once. August’s one-second margin and the separate manifest cost matter when scheduling a recovery. A month containing Finance changes or a global report rewrite may take longer.
- **Record availability.** The runner totals, individual tuning trials and compression measurements are retained here as reported results. The available application timings support the rebuild comparison, but they cannot reproduce the exact runner totals. The individual tuning and compression measurements could not be independently checked from the retained outputs.
- **Measurement gaps.** The compression experiment measured stored bytes and query duration. It did not establish per-codec scan bytes. The live compaction measured file counts, active sizes and row counts. A matched query before and after compaction was unavailable, so I make no claim about its effect on query runtime or bytes scanned.
- **Interpretation.** Peak memory includes the container’s processes. Cumulative task times can overlap. A Spark task’s input counter, a compressed file’s size and physical disk traffic measure different things. I used each only for its stated comparison.
