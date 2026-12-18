# Runtime and performance report

## Target

Evaluate whether Kloud Kart can process its historical data
at today's volume and at approximately triple that volume
without purchasing additional infrastructure.

The performance requirements are:

- Identify where and why the supplied Pandas report fails,
  including its peak memory and largest successful tested scale.
- Execute an equivalent Spark report under the supplied
  resource limits.
- Explain execution performance using measured stage, shuffle,
  spill and task-distribution evidence.
- Measure the effect of partitioning, shuffle settings,
  adaptive execution and curated file layout.
- Complete a full curated history rebuild in under 20 minutes.
- Reprocess one month in under 3 minutes without changing
  unrelated monthly partitions.

## Method

### Hardware / container spec

All reported benchmark executions used the supplied Docker
environment and cohort_1 historical exports.

| Resource | Pandas | Spark |
|---|---:|---:|
| CPU allocation | 2 | 4 |
| Memory limit | 2,048 MiB | 6,144 MiB |
| Swap allowance | 0 | 0 |
| Execution environment | Local container | Local container |
| Spark version | N/A | 4.1.2 |
| Shuffle partitions | N/A | 200 |
| Adaptive Query Execution | N/A | Enabled |
| Maximum file partition bytes | N/A | 128 MiB |

Resource limits were verified from the container's control
group configuration before benchmark execution.

Peak memory was obtained from the container's memory.peak
counter. Memory exhaustion was verified using memory.events
and Docker's OOMKilled status.

No resource limits were increased during the experiments.

### What was timed, from which event to which event

The supplied Pandas analyst script was executed without
changing its reporting logic.

The benchmark wrapper measured elapsed time from launching
the analyst process until its completion or failure.

The equivalent Spark implementation preserved the analyst's
promotion-window calculations, event counts, distinct order
counts, cancellation exclusion and revenue calculations.

The Spark workload timer started after Spark session
initialisation and included source contract checks, source
reading, transformations, aggregation, result collection
and report writing.

Total Spark elapsed time additionally included session
initialisation, validation where requested and shutdown.

The 0.025x Spark execution included additional validation
of loaded record counts and comparison against the Pandas
report. This validation was excluded from its workload
runtime but included in total elapsed time and peak memory.

The raw analyst benchmark is separate from the curated
history rebuild. It deliberately preserves the original
analyst report's logic rather than applying the curated
pipeline's deduplication, Finance corrections or ordinary-day
promotion comparisons.

### Runs, warm or cold, and which figure is reported

Each reported processing benchmark represents one measured
execution in a newly launched container.

Operating-system and storage caches were not explicitly
cleared. Therefore, these executions cannot be classified
as controlled cold-cache or warm-cache measurements.

The recorded elapsed times are individual observations,
not statistically established median or p95 estimates.

Failed executions report time to failure rather than
successful report runtime.

The tested datasets were:

| Dataset | Generator scale | Approximate disk footprint |
|---|---:|---:|
| dev | 0.020x | 113 MiB |
| benchmark_0025 | 0.025x | 123 MiB |
| benchmark_0035 | 0.035x | 142 MiB |
| benchmark_005 | 0.050x | 170 MiB |
| history | 1.000x | 2.1 GiB |
| history_3x | 3.000x | 5.7 GiB |

The triple-volume dataset was generated using a separate
experimental copy of generate_history.py, with the maximum
permitted scale extended from 2.0 to 3.0.

The original generator, original raw exports and existing
curated tables were preserved.

### How to reproduce

Run the Pandas benchmark:

    docker compose --profile baseline run --rm --entrypoint python pandas /home/jovyan/work/jobs/14_benchmark_pandas.py --dataset history

Replace history with the required dataset name to reproduce
the other Pandas experiments.

Run the equivalent Spark benchmark at the largest successful
Pandas scale:

    docker compose run --rm spark python /home/jovyan/work/jobs/15_benchmark_spark.py --dataset benchmark_0025 --validate-counts --reference /home/jovyan/work/evidence/pandas_benchmark_0025_c2162fb9988249dca8b63ed8841e83ed.csv

Run Spark at today's volume:

    docker compose run --rm spark python /home/jovyan/work/jobs/15_benchmark_spark.py --dataset history

Run Spark at triple volume:

    docker compose run --rm spark python /home/jovyan/work/jobs/15_benchmark_spark.py --dataset history_3x

Start the Spark History Server:

    docker compose --profile history up -d

Open:

    http://localhost:18080

The recorded Spark applications are:

| Dataset | Application ID |
|---|---|
| 0.025x | local-1797605014502 |
| 1x | local-1797605156836 |
| 3x | local-1797606100071 |

Benchmark reports, execution plans, stage metrics, task
summaries and visual evidence are retained in work/evidence/.

## Results

### Pandas capacity investigation

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---:|---:|---:|---:|---|
| Pandas 0.020x | 1 | N/A | N/A | 37.956s | Yes - completed |
| Pandas 0.025x | 1 | N/A | N/A | 36.353s | Yes - completed |
| Pandas 0.035x | 1 | N/A | N/A | N/A | No - OOM |
| Pandas 0.050x | 1 | N/A | N/A | N/A | No - OOM |
| Pandas 1x | 1 | N/A | N/A | N/A | No - OOM |
| Pandas 3x | 1 | N/A | N/A | N/A | No - OOM |

For successful single-run scenarios, the Worst column
contains the only observed runtime. Failed runs have no
successful runtime.

The target in this table is successful report completion
within the assigned resource limits.

| Scale | Peak memory | Allocation used | Time to failure | Outcome |
|---|---:|---:|---:|---|
| 0.020x | 1,604.74 MiB | 78.36% | N/A | Success |
| 0.025x | 1,759.27 MiB | 85.90% | N/A | Success |
| 0.035x | 2,048 MiB | 100% | 31.195s | OOM killed |
| 0.050x | 2,048 MiB | 100% | 35.443s | OOM killed |
| 1x | 2,048 MiB | 100% | 35.354s | OOM killed |
| 3x | 2,048 MiB | 100% | 11.781s | OOM killed |

The largest successful tested Pandas scale was 0.025x,
which loaded 2,701,380 clickstream records and 133,211
order lines and produced 74 promotion records.

It consumed 1,759.27 MiB of its 2,048 MiB allocation,
leaving approximately 288.73 MiB of memory headroom.

The smallest tested failing scale was 0.035x.

The exact maximum sustainable scale was not established.

#### Where Pandas failed

The failing executions stopped after logging the start of
clickstream file reading and before logging the start of
order file reading.

The supplied script eagerly reads the Parquet files into
individual DataFrames and concatenates them into a larger
DataFrame.

It subsequently converts timestamps and joins the events
with the product catalogue.

These operations can require substantial memory for the
source DataFrames, combined DataFrame and intermediate
results.

The evidence establishes memory exhaustion during
clickstream preparation. It does not identify the exact
allocation or operation that triggered the failure.

The failures were confirmed by:

- Container peak memory reaching 2,048 MiB.
- A recorded out-of-memory kill.
- Analyst child-process exit code -9.
- Docker OOMKilled=true.
- No completed promotion report.

The original Pandas implementation is therefore unsuitable
for the tested full historical workload within its assigned
resource allocation.

### Equivalent Spark workload

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---:|---:|---:|---:|---|
| Spark 0.025x | 1 | N/A | N/A | 68.632s | Yes - completed |
| Spark 1x | 1 | N/A | N/A | 79.205s | Yes - completed |
| Spark 3x | 1 | N/A | N/A | 127.365s | Yes - completed |

| Scale | Workload runtime | Total elapsed | Peak memory | Allocation used |
|---|---:|---:|---:|---:|
| 0.025x | 68.632s | 83.388s | 1,841.91 MiB | 29.98% |
| 1x | 79.205s | 84.540s | 3,555.75 MiB | 57.87% |
| 3x | 127.365s | 135.652s | 2,874.75 MiB | 46.79% |

All three Spark executions completed successfully and
produced 74 promotion records with nine output columns.

At 0.025x, the Spark implementation loaded the same
2,701,380 clickstream records and 133,211 order lines
reported by Pandas.

The report comparison detected no differences across the
74 promotion records.

Pandas completed the small workload faster, while Spark
completed the larger workloads that Pandas could not
complete within its allocated resources.

### Actual volume comparison

The main processing stages reported the following input
record counts:

| Metric | 1x | 3x | Ratio |
|---|---:|---:|---:|
| Clickstream input records | 107,923,377 | 323,905,718 | 3.001x |
| Order input records | 5,310,290 | 15,928,907 | 3.000x |
| Clickstream files | 9,229 | 9,291 | 1.007x |
| Order files | 25 | 25 | 1.000x |
| Spark workload runtime | 79.205s | 127.365s | 1.608x |

The observed processing volume was approximately three
times today's volume.

Spark workload runtime increased by 60.80%, rather than
increasing proportionally with the input record count.

These are execution-stage input metrics, not a replacement
for the independent raw-source reconciliation counts.

### Spark execution metrics

| Metric | 0.025x | 1x | 3x |
|---|---:|---:|---:|
| Completed stages | 18 | 12 | 13 |
| Tasks | 9,799 | 9,522 | 9,645 |
| Input MiB | 92.72 | 189.50 | 414.46 |
| Shuffle read MiB | 0.28 | 2.97 | 7.94 |
| Shuffle write MiB | 0.27 | 2.96 | 7.93 |
| Memory spill MiB | 0 | 0 | 0 |
| Disk spill MiB | 0 | 0 | 0 |
| Cumulative task GC time | 7.023s | 4.425s | 9.566s |

The 0.025x application includes additional validation
stages. The primary scalability comparison therefore
uses the 1x and 3x applications.

Both completed without reported execution spill.

The triple-volume application recorded 7.93 MiB of
shuffle writes. This represents approximately 1.91%
of its cumulative reported stage input bytes.

The final physical execution plan confirms:

- Column pruning.
- Predicate pushdown.
- Broadcast joins.
- Partial aggregation.
- Broadcast exchange reuse.
- Adaptive shuffle partition coalescing.
- Adaptive conversion of selected sort-merge joins
  into broadcast hash joins.

These execution strategies are consistent with the
observed low shuffle volume and successful processing
within the assigned memory allocation.

Their individual performance contributions have not yet
been isolated through controlled experiments.

### File-discovery overhead

The triple-volume Spark Jobs tab identifies two initial
file-discovery jobs.

| Source | Paths discovered | Duration |
|---|---:|---:|
| Legacy clickstream | 69 | 2s |
| Platform clickstream | 9,222 | 40s |

Together, these jobs accounted for 9,291 tasks, or
approximately 96.3% of the application's completed-stage
task count.

The platform file-discovery job alone took 40 seconds.

This establishes that a substantial portion of the workload
involves discovering source files rather than processing
business records.

The raw exports must remain unchanged. The finding supports
investigating curated file layout and compaction rather
than modifying the original source files.

### Uneven task execution

| Workload | Tasks | Median duration | Maximum duration | Max/median |
|---|---:|---:|---:|---:|
| Clickstream 1x | 303 | 159ms | 6,108ms | 38.42x |
| Clickstream 3x | 332 | 420ms | 5,342ms | 12.72x |
| Orders 1x | 9 | 1,370ms | 2,127ms | 1.55x |
| Orders 3x | 10 | 3,599ms | 4,388ms | 1.22x |

| Workload | Minimum records | Median records | Maximum records | Max/median |
|---|---:|---:|---:|---:|
| Clickstream 1x | 23,796 | 43,059 | 5,315,467 | 123.45x |
| Clickstream 3x | 0 | 131,103 | 6,297,434 | 48.03x |
| Orders 1x | 152,021 | 425,898 | 1,096,036 | 2.57x |
| Orders 3x | 456,492 | 1,274,591 | 2,935,401 | 2.30x |

The clickstream stages exhibit substantial input-record
imbalance and uneven task durations.

The source layout, including monthly legacy files, daily
platform files and numerous small microbatch files, is
a plausible contributor to this imbalance.

The independent task distributions do not establish that
the task with the most records was also the slowest task.

The order stages exhibit substantially lower imbalance.

Neither workload recorded execution spill. Additional
memory, key salting and repartitioning are therefore not
introduced without a demonstrated need.

### Curated pipeline performance targets

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---:|---:|---:|---:|---|
| Earlier full curated rebuild | 1 | N/A | N/A | 19m06.4s | Yes - earlier implementation |
| Monthly dry-run | 1 | N/A | N/A | 168s | Not established |
| Final full curated rebuild | Pending | N/A | N/A | N/A | Pending |
| Final monthly apply | Pending | N/A | N/A | N/A | Pending |

The earlier full rebuild completed within the 20-minute
requirement, with 53.6 seconds of headroom.

The monthly dry-run completed in 168 seconds. However,
it did not measure the complete publication and validation
of a monthly reprocessing operation.

The under-three-minute monthly apply target is therefore
not yet established.

The earlier rebuild measurement must also be distinguished
from the final implementation containing the additional
publication and recovery safeguards.

### Supporting evidence

Pandas measurements:

- evidence/pandas_dev_fed3dfd122bf4acfa12a733d5db434f6.json
- evidence/pandas_benchmark_0025_c2162fb9988249dca8b63ed8841e83ed.json
- evidence/pandas_benchmark_0035_116df150aab74890b50711d6948c5e30.json
- evidence/pandas_benchmark_005_8e6a7c6bb4d7496886a21a02f9f8d7eb.json
- evidence/pandas_history_b0bd3b5b225141fe933509a697202266.json
- evidence/pandas_history_3x_93c19a0a589842798573327f35dae4b2.json

Spark measurements:

- evidence/spark_benchmark_0025_1186215c7b904fc49218706946c5af7d.json
- evidence/spark_history_be310f32f0df4c3d86441379ece051dd.json
- evidence/spark_history_3x_35a5c0467a78473881c613dcff1279d9.json
- evidence/spark_history_3x_35a5c0467a78473881c613dcff1279d9.plan.txt
- evidence/spark_stage_metrics.csv
- evidence/spark_task_skew.csv
- evidence/spark_task_input_distribution.csv

Spark UI evidence:

![Triple-volume completed jobs](../evidence/spark_3x_completed_jobs.png)

![Triple-volume completed stages](../evidence/spark_3x_completed_stages.png)

![Today's volume task distribution](../evidence/spark_1x_clickstream_task_metrics.png)

![Triple-volume task distribution](../evidence/spark_3x_clickstream_task_metrics.png)

[Triple-volume adaptive execution DAG](../evidence/spark_3x_adaptive_execution_dag.svg)

## Before / after

### Processing implementation comparison

| Query / stage | Before | After | Change |
|---|---|---|---|
| Analyst report 0.025x | Pandas: 36.353s | Spark: 68.632s | Spark 88.79% slower |
| Analyst report 1x | Pandas: OOM | Spark: 79.205s | Successful completion |
| Analyst report 3x | Pandas: OOM | Spark: 127.365s | Successful completion |
| Report correctness 0.025x | 74 promotions | 74 promotions | No detected differences |

This comparison measures two processing implementations
under their respective assigned resource allocations.

It is not an isolated comparison of processing engines
under identical hardware conditions.

### Volume comparison

| Query / stage | Before | After | Change |
|---|---|---|---|
| Spark report runtime | 79.205s | 127.365s | +60.80% |
| Clickstream input records | 107,923,377 | 323,905,718 | +200.12% |
| Order input records | 5,310,290 | 15,928,907 | +199.96% |
| Peak container memory | 3,555.75 MiB | 2,874.75 MiB | -19.15% |
| Shuffle write | 2.96 MiB | 7.93 MiB | +167.91% |
| Memory spill | 0 MiB | 0 MiB | No change |
| Disk spill | 0 MiB | 0 MiB | No change |
| Clickstream median task duration | 159ms | 420ms | +164.15% |
| Clickstream maximum task duration | 6,108ms | 5,342ms | -12.54% |
| Clickstream input imbalance | 123.45x | 48.03x | -61.09% |

The reduction in observed peak memory and maximum task
duration at triple volume is recorded as a measured outcome.

It is not attributed to AQE, garbage collection or another
specific optimisation without controlled evidence.

### Execution tuning

| Query / stage | Before | After | Change |
|---|---|---|---|
| Shuffle partition configuration | 200 | Pending | Pending |
| Adaptive Query Execution | Enabled | Pending | Pending |
| File partition sizing | 128 MiB | Pending | Pending |

The current execution plan confirms that adaptive execution
was active. Its isolated runtime benefit remains unmeasured.

### Curated partition layout

The existing curated tables use monthly partitioning.

Adwoa's baseline query measurements were recovered from
the existing Spark execution evidence.

| Query / stage | Before | After | Change |
|---|---|---|---|
| Events: 90 days, all categories | 1.535s | Pending | Pending |
| Events: 90 days, Phones | 1.048s | Pending | Pending |
| Events: one day, Phones | 0.272s | Pending | Pending |
| Orders: 90 days, all categories | 1.574s | Pending | Pending |
| Orders: 90 days, Phones | 0.738s | Pending | Pending |
| Orders: one day, Phones | 0.225s | Pending | Pending |

The baseline represents the median of three measured
executions per query following one warm-up execution.

The corresponding baseline input-byte measurements are:

| Query | Input bytes before | Input bytes after |
|---|---:|---:|
| Events: 90 days, all categories | 738,884 | Pending |
| Events: 90 days, Phones | 1,086,472 | Pending |
| Events: one day, Phones | 434,802 | Pending |
| Orders: 90 days, all categories | 238,134 | Pending |
| Orders: 90 days, Phones | 436,650 | Pending |
| Orders: one day, Phones | 145,670 | Pending |

Supporting baseline evidence:

- evidence/adwoa_before_b6032e4de9404479b93e64423e8fe94d.json
- evidence/adwoa_before_recovered_e5d08aef0afb45399b4468f428aea567.json

The after measurements will be recorded following the
controlled partition-layout investigation.

### File layout and maintenance

| Query / stage | Before | After | Change |
|---|---|---|---|
| Curated live file count | Pending consolidation | Pending | Pending |
| Average data-file size | Pending consolidation | Pending | Pending |
| Compression comparison | Pending | Pending | Pending |
| Compaction effect | Pending consolidation | Pending | Pending |
| Snapshot expiry effect | Pending | Pending | Pending |
| Orphan-file cleanup effect | Pending | Pending | Pending |

Existing maintenance evidence will be reused where applicable.
No maintenance operation will be repeated solely to populate
this table.

## Caveats

- The processing benchmarks used the assigned but unequal
  resource allocations. They do not isolate engine efficiency
  under identical hardware conditions.

- Each volume benchmark has one measured execution.
  Statistically meaningful median, p95 and run-to-run
  variability estimates are unavailable.

- The operating-system cache state was not controlled.

- Spark workload runtime excludes session initialisation,
  while total elapsed time includes it. The Pandas wrapper
  includes analyst-process startup and polling overhead.

- Peak memory represents container-level consumption,
  including runtime and supporting processes. It is not
  exclusively DataFrame or JVM execution memory.

- The exact Pandas allocation responsible for memory
  exhaustion was not identified.

- The largest successful tested Pandas scale was 0.025x.
  The exact capacity boundary remains unverified.

- Spark and Pandas report equivalence was established at
  0.025x only. Pandas failed at 1x and 3x, preventing
  equivalent independent comparisons at those scales.

- The triple-volume generator required an experimental
  extension beyond the original supported scale limit.
  The original generator was preserved.

- The analyst benchmark does not establish that the entire
  curated pipeline meets its performance targets at
  triple volume.

- Stage input metrics are cumulative execution measurements
  and must not be interpreted as unique source-storage size
  or independent raw-row reconciliation.

- Task-duration and input-record distributions establish
  imbalance but do not independently establish join-key
  skew or a causal relationship between individual tasks.

- Zero execution spill does not mean zero memory pressure,
  zero disk I/O or zero operational risk.

- The isolated benefits of shuffle tuning, adaptive
  execution and partition evolution remain outstanding.

- The monthly dry-run does not establish the complete
  monthly apply runtime.

- DuckDB was considered but was not available in the
  supplied environment and was not benchmarked. Its
  suitability remains unverified.

- Existing historical snapshots and Module 5B references
  must remain protected during subsequent experiments.  