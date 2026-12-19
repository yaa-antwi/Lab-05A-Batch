# ADR-004: Keep adaptive execution and limit the broadcast hint to resend IDs

- **Status:** Accepted
- **Date:** 2026-12-19
- **Decision owner:** Data Engineer

## Context

At 1×, the slowest clickstream task took 6,108 ms against a median of 159 ms. The largest input contained 123.45 times the median records. At 3× the corresponding ratios were 12.72 for time and 48.03 for records. These measurements identify uneven input work without establishing that one category caused it.

## Decision

I will keep adaptive execution, 200 initial shuffle partitions and 128 MiB input partitions. During rebuilds I will request a broadcast of distinct resend IDs only when the existing resend count is between 1 and 500,000, leaving larger or unknown sets to Spark.

## Alternatives considered

### Alternative A: Split file input into 64 MiB tasks

- **How it would work:** Halve the maximum input partition size while keeping the shuffle and adaptive settings constant.
- **Why it is attractive:** The slowest event scan task fell from 9,064 to 5,573 ms in the controlled runs.
- **Why rejected:** The scan grew from 303 to 611 tasks. The report took 161.387s against 150.934s for the control despite reading the same total input.

### Alternative B: Reduce shuffle partitions or disable adaptive execution

- **How it would work:** Test 32 initial partitions with adaptive execution, then separately test 200 with adaptive execution disabled.
- **Why it is attractive:** Fewer partitions could reduce task overhead. A fixed plan could make task counts more predictable.
- **Why rejected:** The two runs took 161.237s and 174.397s respectively. Disabling adaptation added 666 tasks and increased shuffle reads from 2.956 to 5.003 MiB.

## Consequences

- **What this buys:** The trial requested the hint for 429,495 IDs. Resend verification fell from about 114.6s to 70.3s and all 11 fields still matched.
- **What this costs:** Broadcasting consumes memory. The cap limits the number of keys but cannot guarantee their byte size.
- **What it costs the client if I am wrong:** An oversized broadcast could interrupt the rebuild and delay the report. Removing payload validation would risk counting repeat deliveries as new activity.
- **What would make me revisit this:** I would reassess the plan if IDs become wider, resends exceed the cap, spill appears or slow tasks repeatedly delay the rebuild.

## What this survives

A larger resend population can use the normal planner. The full rebuild improved from 1,234.170s to 1,093.470s in the comparison. Other stages also improved, so the entire saving cannot be assigned to the hint. Input partition size and the Iceberg output file target are independent settings.
