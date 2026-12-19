# ADR-005: Allow one publisher and protect the historical handover with Iceberg tags

- **Status:** Accepted
- **Date:** 2026-12-19
- **Decision owner:** Data Engineer

## Context

A full rebuild changes nine tables. A monthly correction can change several monthly outputs and the global promotion report. Iceberg commits each table separately. If a writer stops between commits, direct readers can observe different generations of those tables. Module 5B needs a stable starting point while corrections continue.

## Decision

I will use a nonblocking exclusive lock for publication and shared locks for cooperating readers, recording the original snapshots and each in-flight write before committing. I will block guarded access until verification or confirmed restoration and pin the nine handover snapshots with the module_5b_baseline tag.

## Alternatives considered

### Alternative A: Rely on Iceberg commits alone

- **How it would work:** Let each writer commit independently and let readers query the latest version of each table.
- **Why it is attractive:** Independent writes support more concurrency, and each successful table commit exposes a complete snapshot.
- **Why rejected:** An order correction can become visible before its revised promotion totals. Per-table atomicity cannot guarantee a consistent report across tables.

### Alternative B: Queue writers behind blocking locks

- **How it would work:** Wait for each required table lock as the job reaches that table.
- **Why it is attractive:** Requests can finish automatically after competing work releases its locks.
- **Why rejected:** Two jobs taking locks in different orders can wait on each other. A single nonblocking admission decision avoids that cycle and makes contention visible.

## Consequences

- **What this buys:** In the contention test, one of 100 writers entered and 99 returned busy. In a separate interruption rehearsal, the guarded reader stopped and the direct reader still saw all 74 original rows. The retry verified 250,000 replacement rows.
- **What this costs:** Writers must retry after a busy response. Interrupted runs require review. Protected snapshots retain older files and use storage.
- **What it costs the client if I am wrong:** A mixed report could mislead Nana or cause Module 5B to start from inconsistent totals. An incorrect rollback could undo another writer’s work.
- **What would make me revisit this:** I would replace local file locking with shared coordination and explicit version selection before moving writers to independent hosts or allowing direct consumers to require cross-table consistency.

## What this survives

A stopped process releases its kernel lock. The pending marker survives and prevents automatic publication. Recovery checks the current snapshot, its parent and the writer before any rollback. An unchanged snapshot needs no rollback. The lock protects only participating processes sharing the Docker volume. Direct readers needing a stable handover must use the protected versions.
