# ADR-002: Partition large facts by business month and favour Zstandard compression

- **Status:** Accepted
- **Date:** 2026-12-19
- **Decision owner:** Data Engineer

## Context

Adwoa frequently compares the last 90 days by day and category. Monthly corrections must leave other months alone. I tested 16,351,581 events in a populated experimental table. Adding a column and then a category partition field left the same snapshot, three files and 267,553,440 bytes in place. Replacing August then produced five new-layout files alongside two original files.

## Decision

I will retain monthly partitions for the large live facts, use Zstandard for new event files with a 128 MiB target and compact fragmented small tables when their file counts justify it. I will keep category available as a query filter.

## Alternatives considered

### Alternative A: Partition by month and category

- **How it would work:** Add category to the existing partition specification and let subsequent writes use the new layout.
- **Why it is attractive:** After physically rewriting the sample, the median 90-day Phones query fell from 1.599s to 0.748s. The all-category query fell from 2.902s to 1.631s.
- **Why rejected:** The rewrite increased files from 3 to 15. Measured all-category input rose from 233,904 to 1,151,810 bytes. Phones input barely changed. The metadata change alone left scan bytes unchanged.

### Alternative B: Use Snappy for event files

- **How it would work:** Keep monthly partitions and write the same records with Snappy.
- **Why it is attractive:** The 90-day Phones query took 1.302s with Snappy and 1.397s with Zstandard.
- **Why rejected:** Snappy occupied 362.772 MiB across five files. Zstandard used 260.140 MiB across four files, wrote in 60.218s versus 68.813s and ran the broad query in 2.203s versus 3.032s.

## Consequences

- **What this buys:** Monthly replacement follows the business calendar. The codec trial saved 28.29% of storage.
- **What this costs:** Some category queries take longer. The 128 MiB target is a guide. Zstandard files averaged 65.035 MiB in the trial.
- **What it costs the client if I am wrong:** An unsuitable layout delays Adwoa’s analysis or makes monthly corrections miss their deadline.
- **What would make me revisit this:** I would reconsider category partitioning if repeated full-history tests show faster daily category queries without excessive small files or slower monthly recovery.

## What this survives

New categories can enter the product catalogue without a partition redesign. The trial demonstrated mixed partition specifications and preserved old records. The live tables retained their monthly layout. For the 74-row promotion report, compaction reduced 63 active files to one while preserving the protected historical version.
