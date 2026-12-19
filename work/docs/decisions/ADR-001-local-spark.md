# ADR-001: Run the batch pipeline on one machine and defer cluster rental

- **Status:** Accepted
- **Date:** 2026-12-19
- **Decision owner:** Data Engineer

## Context

Nana needs the two-year history rebuilt in under 20 minutes and one month replaced in under three minutes. There is no cloud budget. Today’s exports contain 107,923,388 shopper events and 5,310,290 order-line versions. I also tested the analyst’s report on a separately generated 3× history.

| Scale | Pandas, 2 CPUs and 2 GiB | Local Spark, 4 CPUs and 6 GiB |
|---|---|---|
| 0.025× | 36.353s, 1,759.27 MiB peak | 83.388s, 1,841.91 MiB peak |
| 1× | Killed at 35.354s, 2,048 MiB peak | 84.540s, 3,555.75 MiB peak |
| 3× | Killed at 11.781s, 2,048 MiB peak | 135.652s, 2,874.75 MiB peak |

Both containers had swap disabled. Times include startup within the benchmark and any requested validation. At 0.025× all 74 promotion rows agreed. The optimised curated rebuild separately finished in 18m 13.470s at 1×. The three applied months took 135.2s to 179.0s.

## Decision

I will run Spark locally for the curated history and keep the single-machine report at both tested volumes. I will measure the complete 3× rebuild before making a capacity commitment for next year.

## Alternatives considered

### Alternative A: Keep the supplied Pandas report

- **How it would work:** Load every file into a DataFrame, concatenate the frames and calculate the promotions in memory.
- **Why it is attractive:** It is familiar to Adwoa and finished first on the largest sample both engines completed.
- **Why rejected:** It exhausted its memory at 0.035×, 1× and 3×. Even the 0.025× sample used 86% of its limit.

### Alternative B: Rent a Spark cluster

- **How it would work:** Distribute scans, joins and writes across several machines.
- **Why it is attractive:** Extra workers could help with larger rebuilds or concurrent work.
- **Why rejected:** The local report completed at 3×. No cluster measurement establishes a saving that justifies a recurring bill.

## Consequences

- **What this buys:** Adwoa can run the measured workloads on existing hardware.
- **What this costs:** Spark adds startup time, configuration and maintenance. The comparison used different resource limits.
- **What it costs the client if I am wrong:** If local capacity runs out, Nana may receive stale figures. Renting early would spend money without a demonstrated need.
- **What would make me revisit this:** Repeated representative rebuilds at or above 1,200s, monthly replacements at or above 180s, or missed reporting deadlines would trigger a capacity review. I would price a larger local machine and a cluster against the same workload.

## What this survives

The report completed at the highest tested volume of 3×. The volume at which a cluster becomes necessary remains unknown. One successful optimised build and a one-second margin on August do not guarantee future deadlines.
