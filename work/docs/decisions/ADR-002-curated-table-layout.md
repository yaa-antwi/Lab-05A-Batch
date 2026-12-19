# ADR-002: Partition large facts by business month and favour Zstandard compression

- **Status:** Accepted
- **Date:** 2026-12-19
- **Decision owner:** Data Engineer

## Context

Adwoa frequently analyses the last 90 days by day and category. Monthly corrections must replace the affected business month without disturbing other months or the historical tables required by Module 5B.

I tested partition evolution and compression using 16,351,581 events covering July to September 2026. I also measured the effect of compaction on the 74-row promotion report.

## Decision

I will retain monthly partitions for the large curated facts, use Zstandard compression for new event files with a 128 MiB target and compact fragmented tables when their file counts justify it. Category will remain available as a query filter.

## Alternatives considered

### Alternative A: Partition by month and category

- **How it would work:** Add category to the existing monthly partition specification and rewrite existing files to adopt the new layout.
- **Why it is attractive:** After the physical rewrite, the median 90-day all-category query fell from 1.571s to 0.883s. The 90-day Phones query fell from 1.023s to 0.488s and the one-day Phones query fell from 0.420s to 0.195s.
- **Why rejected:** The rewrite increased the file count from 3 to 15. An earlier scan measurement showed that all-category input increased from 233,904 to 1,151,810 bytes, while Phones input changed very little. The metadata change alone did not reorganise existing files. Monthly partitioning keeps corrections simpler and limits file growth.

### Alternative B: Use Snappy for event files

- **How it would work:** Retain monthly partitions and write the same event records using Snappy compression.
- **Why it is attractive:** In the original compression experiment, Snappy completed the 90-day Phones query in 1.302s compared with 1.397s for Zstandard.
- **Why rejected:** Snappy occupied 362.772 MiB across five files. Zstandard occupied 260.140 MiB across four files and reduced write time from 68.813s to 60.218s. The subsequent read diagnostic also favoured Zstandard across all three queries. The median 90-day all-category query fell from 1.417s to 1.149s, while the 90-day Phones query fell from 0.837s to 0.699s.

### Alternative C: Leave small files uncompacted

- **How it would work:** Retain the files produced by successive writes and allow queries to read them individually.
- **Why it is attractive:** This avoids the additional processing and storage required to rewrite files.
- **Why rejected:** The promotion report contained 74 rows spread across 63 active files. Compaction reduced this to one file. Median read time fell from 0.431s to 0.106s and measured input fell from 420,168 to 6,460 bytes.

## Consequences

- **What this buys:** Monthly replacement follows the business calendar. Zstandard reduced storage by 28.29% in the compression experiment. Compaction reduced the promotion report's median read time by 75.41%.
- **What this costs:** Some category queries take longer under monthly partitioning. Compaction requires additional processing. The 128 MiB file target is a guide, and the Zstandard files averaged 65.035 MiB in the experiment.
- **What it costs the client if I am wrong:** An unsuitable layout could delay Adwoa's analysis, increase storage costs or cause monthly corrections to exceed the three-minute deadline.
- **What would make me revisit this:** I would reconsider category partitioning if repeated full-history measurements showed faster category queries without excessive file growth or slower monthly reprocessing.

## What this survives

New categories can enter the product catalogue without requiring a partition redesign.

The evolution experiment verified that old and new partition specifications could coexist. Replacing August preserved the other months, and the historical snapshot remained readable. The final rewritten table matched the original records.

The experiments preserved all nine protected historical tags and the live curated snapshots required by Module 5B.