# ADR-001: Retain local Spark for historical processing without purchasing additional infrastructure

- **Status:** Accepted
- **Date:** 2026-12-18
- **Decision owner:** Data Engineer

## Context

Kloud Kart needs to process two years of historical clickstream
and order data reliably while preparing for an expected
threefold increase in transaction volume.

The existing Pandas analyst report was tested against Spark
using the resource limits specified in the lab.

Pandas was allocated 2 CPUs and 2 GiB of memory, while Spark
was allocated 4 CPUs and 6 GiB of memory. Neither container
was permitted to use swap.

The measured results were:

| Scale | Pandas runtime | Pandas peak memory | Spark workload runtime | Spark peak memory |
|---|---:|---:|---:|---:|
| 0.025x | 36.353s | 1,759.27 MiB | 68.632s | 1,841.91 MiB |
| 1x | Failed after 35.354s | 2,048 MiB | 79.205s | 3,555.75 MiB |
| 3x | Failed after 11.781s | 2,048 MiB | 127.365s | 2,874.75 MiB |

Pandas completed successfully at 0.025x but failed at 0.035x,
0.05x, 1x and 3x because it exhausted its allocated memory.

The largest successful tested Pandas scale was 0.025x.
The exact failure threshold remains unverified.

At 0.025x, both implementations produced 74 promotion records
with no differences detected by the report comparison.

Spark processed approximately 108 million clickstream records
at today's volume and 324 million at triple volume, with no
reported execution spill.

The triple-volume experiment used a separate copy of the
supplied generator with its maximum scale extended from 2.0
to 3.0. The original generator and historical exports were
preserved.

These results compare the implementations under their
assigned resource limits, not under identical hardware
allocations.

## Decision

We retain Spark running locally within the existing
4-CPU, 6-GiB allocation for historical processing and retain
Pandas for small, bounded workloads.

We do not recommend purchasing additional processing
infrastructure because the tested analyst workload completed
successfully at both today's volume and triple volume.

## Alternatives considered

### Alternative A: Retain the existing Pandas implementation

- **How it would work:** Continue loading the historical
  Parquet files into memory and calculating promotion metrics
  using the existing analyst script.

- **Why it is attractive:** It is familiar to the analyst,
  requires fewer allocated resources and completed the
  0.025x workload faster than Spark.

- **Why rejected:** It exhausted its 2-GiB memory allocation
  at today's volume and triple volume. Its eager file loading
  and concatenation approach does not provide sufficient
  capacity for the tested historical workload.

### Alternative B: Use a single-machine analytical engine such as DuckDB

- **How it would work:** Query the Parquet exports directly
  using a disk-backed analytical engine with column pruning,
  predicate pushdown and bounded-memory execution.

- **Why it is attractive:** It could reduce memory pressure
  without requiring a distributed processing cluster.

- **Why rejected:** DuckDB was not available in the supplied
  environment and was not benchmarked. Replacing the tested
  implementation would introduce additional integration and
  validation work without a demonstrated benefit.

  Its suitability remains unverified; it has not been
  established that DuckDB cannot handle the workload.

### Alternative C: Deploy a distributed Spark cluster

- **How it would work:** Distribute processing across multiple
  machines to increase available computing capacity and
  memory.

- **Why it is attractive:** It provides additional capacity
  for larger workloads and future processing requirements.

- **Why rejected:** The existing local Spark environment
  completed the tested workload at today's volume and triple
  volume. Purchasing additional infrastructure would introduce
  costs and operational complexity without a demonstrated
  capacity requirement.

## Consequences

- **What this buys:**
  - Successful historical analyst report execution at today's
    volume and triple volume.
  - No immediate additional infrastructure expenditure.
  - Partition-based processing instead of loading the entire
    historical dataset into memory.
  - Integration with the existing curated Iceberg tables.
  - A measured basis for future capacity decisions.

- **What this costs:**
  - Higher allocated CPU and memory resources than the
    original Pandas environment.
  - Additional processing overhead for small workloads.
  - Continued monitoring of memory consumption, task
    distribution, file layout and execution performance.
  - File-discovery overhead associated with numerous small
    source files. At triple volume, discovering 9,222 platform
    clickstream paths took 40 seconds.

- **What it costs the client if I am wrong:**
  - Historical reports may become slower as data volume or
    processing complexity increases.
  - Processing deadlines may be missed if future workloads
    exceed the existing resource allocation.
  - Additional infrastructure may eventually be required,
    resulting in expenditure that was not anticipated.

- **What would make me revisit this:**
  - Repeated failure to meet the full-rebuild or monthly
    reprocessing targets.
  - Memory exhaustion or sustained execution spill under
    representative workloads.
  - Growth beyond the tested volume or substantially more
    complex analytical requirements.
  - A measured alternative that delivers equivalent results
    at lower operational cost.

## What this survives

- Today's historical analyst workload, measured at 79.205s.
- Approximately triple the historical analyst workload,
  measured at 127.365s.
- Uneven clickstream input distribution, with maximum-to-median
  input-record ratios of 123.45x at today's volume and 48.03x
  at triple volume.
- Historical source schema differences handled through
  explicit schemas and compatible projections.
- Large input volumes processed using column pruning,
  predicate pushdown, broadcast joins, partial aggregation
  and adaptive execution.

The executed physical plan confirms that adaptive execution
coalesced shuffle partitions and converted selected sort-merge
joins into broadcast hash joins.

At triple volume, completed stages recorded 7.93 MiB of
shuffle writes and zero reported memory or disk spill.

This decision does not establish that the complete curated
pipeline meets its rebuild and monthly reprocessing targets
at triple volume. Those are separate workloads.

Output equivalence between Pandas and Spark was verified at
0.025x only. Independent output equivalence at 1x and 3x
could not be established because Pandas failed.

The isolated performance benefit of adaptive execution and
shuffle partition tuning remains subject to controlled
before-and-after measurement.

Supporting evidence:

- evidence/pandas_benchmark_0025_c2162fb9988249dca8b63ed8841e83ed.json
- evidence/pandas_benchmark_0035_116df150aab74890b50711d6948c5e30.json
- evidence/pandas_benchmark_005_8e6a7c6bb4d7496886a21a02f9f8d7eb.json
- evidence/pandas_history_b0bd3b5b225141fe933509a697202266.json
- evidence/pandas_history_3x_93c19a0a589842798573327f35dae4b2.json
- evidence/spark_benchmark_0025_1186215c7b904fc49218706946c5af7d.json
- evidence/spark_history_be310f32f0df4c3d86441379ece051dd.json
- evidence/spark_history_3x_35a5c0467a78473881c613dcff1279d9.json
- evidence/spark_stage_metrics.csv
- evidence/spark_task_skew.csv
- evidence/spark_task_input_distribution.csv
- evidence/spark_3x_completed_jobs.png
- evidence/spark_3x_completed_stages.png
- evidence/spark_1x_clickstream_task_metrics.png
- evidence/spark_3x_clickstream_task_metrics.png
- evidence/spark_3x_adaptive_execution_dag.svg
- evidence/spark_history_3x_35a5c0467a78473881c613dcff1279d9.plan.txt