# ADR-005: Serialize curated-table publication using a shared write guard

- **Status:** Accepted
- **Date:** 2026-12-18
- **Decision owner:** Data Engineer

## Context

The full rebuild, monthly reprocessing and promotion-performance
jobs modify related curated tables.

Two jobs attempting to update the same table from the same initial
snapshot could produce conflicting or stale updates. Jobs updating
multiple tables could also deadlock if they acquire locks in
different orders and wait for resources held by each other.

Iceberg guarantees atomic commits at the individual table level,
but not across multiple tables. A failed job could therefore leave
related tables in inconsistent states.

## Decision

Use a single, non-blocking publication guard to coordinate readers
and writers across participating jobs. Reject conflicting operations,
verify snapshot states and block further publication until incomplete
writes have been recovered.

## Alternatives considered

### Alternative A: Rely on Iceberg commits alone

- **How it would work:** Allow jobs to commit independently using
  Iceberg's existing commit mechanisms.
- **Why it is attractive:** Requires less application-level
  coordination.
- **Why rejected:** Individual table commits do not guarantee
  consistency across related tables.

### Alternative B: Use separate locks for each table

- **How it would work:** Each job acquires locks for the tables
  it needs to modify.
- **Why it is attractive:** Allows unrelated tables to be updated
  concurrently.
- **Why rejected:** Jobs acquiring overlapping locks in different
  orders could introduce deadlocks. The current workload does not
  justify this complexity.

## Consequences

- **What this buys:** Prevents conflicting publication and circular
  lock dependencies between participating jobs, detects stale
  snapshots and blocks further publication after incomplete writes.
- **What this costs:** Only one participating writer can publish
  at a time. Rejected jobs must be retried.
- **What it costs the client if I am wrong:** Nana could make
  promotion-budget decisions using inconsistent figures, and
  Module 5B could consume incorrect historical data.
- **What would make me revisit this:** Sustained writer contention,
  unacceptable publication delays or a requirement to coordinate
  writers across multiple machines.

## What this survives

The publication guard passed all 11 tests inside the supplied
Spark container.

| Scenario | Observed result |
|---|---|
| 100 simultaneous competing processes | 1 admitted, 99 rejected as busy |
| Conflicting writes | Exactly 1 simulated write |
| Incompatible reader and writer access | Passed |
| Stale snapshot before publication | Passed |
| Unexpected snapshot movement | Passed |
| Interrupted publication | Passed |
| Partial publication and restoration | Passed |
| Unverified output | Further publication blocked |

The recorded test execution completed in 0.320 seconds.

Evidence: `work/evidence/write_guard_tests.txt`.

The guard prevents circular lock dependencies between participating
jobs through a single, non-blocking lock. It does not protect
against external writers that bypass the guard or provide atomic
transactions across multiple tables.

The tests use simulated table states and do not replace the actual
interrupted-write incident drill.