# ADR-002: Partition large facts by business month and favour Zstandard compression

- **Status:** Accepted
- **Date:** 2026-12-19
- **Decision owner:** Data Engineer

## Context

Adwoa frequently analyses the last 90 days of shopper activity by day and category. Finance also requires individual business months to be corrected without changing other months. Module 5B needs a stable historical reference.

The layout must balance reporting speed, storage consumption and the three-minute monthly replacement target.

I tested partition evolution and compression using 16,351,581 events covering July to September 2026. I also measured the effect of compaction on the 74-row promotion report.

## Decision

I will retain business-month partitioning for the curated event and order tables, favour Zstandard compression for event data and preserve the existing production file-size settings. I will compact fragmented tables when measured improvements justify the additional processing.

## Alternatives considered

### Alternative A: Partition by business month and category

- **How it would work:** Add category to the existing monthly partition specification. New writes would use the revised specification, while existing files would retain their original layout until rewritten.
- **Why it is attractive:** After physically reorganising the experimental table, the median 90-day all-category query fell from 1.571s to 0.883s. The 90-day Phones query fell from 1.023s to 0.488s and the one-day Phones query fell from 0.420s to 0.195s.
- **Why rejected:** Reorganisation increased the active file count from 3 to 15 and reduced the average file size from 85.053 MiB to 17.245 MiB. An earlier measurement recorded an increase in all-category query input from 233,904 to 1,151,810 bytes, while Phones query input changed very little. The three-month experiment demonstrated faster reads, but the additional files and maintenance make a full historical migration difficult to justify without further measurements.

### Alternative B: Use Snappy compression for event files

- **How it would work:** Retain monthly partitioning and write the event records using Snappy compression.
- **Why it is attractive:** Snappy is a practical alternative when processing speed matters more than storage savings. The original compression experiment recorded a faster 90-day Phones query with Snappy at 1.302s compared with 1.397s for Zstandard.
- **Why rejected:** Snappy occupied 362.772 MiB across five files. Zstandard occupied 260.140 MiB across four files and reduced write duration from 68.813s to 60.218s. Subsequent repeated reads favoured Zstandard across all three queries. The median 90-day all-category query fell from 1.417s to 1.149s, with measured input falling from 391,064 to 312,586 bytes. Both layouts returned identical results.

### Alternative C: Leave small files uncompacted

- **How it would work:** Retain the files produced by successive writes and allow queries to read them individually.
- **Why it is attractive:** This avoids additional processing, temporary storage and maintenance scheduling.
- **Why rejected:** The promotion report contained 74 rows spread across 63 active files. Compaction reduced this to one file. Median query duration fell from 0.431s to 0.106s and measured input fell from 420,168 to 6,460 bytes. Both versions returned identical results.

## Consequences

- **What this buys:** Monthly partitioning supports independent business-month replacement. Zstandard reduced storage by 28.29% in the compression experiment. Compaction reduced the promotion report's median query duration by 75.41%. Adwoa can continue filtering by date and category, while Module 5B retains access to the protected historical versions.
- **What this costs:** Monthly partitioning leaves some category queries slower than the physically reorganised layout. Compaction requires additional processing and temporary storage. Historical snapshots can retain older files after compaction, so a reduction in active file size does not immediately release the same amount of disk space.
- **What it costs the client if I am wrong:** Adwoa could wait longer for promotion analysis, storage requirements could increase and monthly corrections could exceed the three-minute deadline. August 2026 completed in 179 seconds, leaving only one second of headroom.
- **What would make me revisit this:** I would reconsider category partitioning if repeated measurements over a longer reporting period demonstrated faster queries without unacceptable file growth or slower monthly replacement. I would revisit compression and file-size settings if storage consumption or measured read performance deteriorated.

## What this survives

The curated clickstream table uses `event_month`. The original and corrected order tables use `order_month`, while the Finance audit uses `affected_order_month`. New product categories can enter the catalogue without requiring a partition redesign.

The compression experiment used a 128 MiB target output file size for both codecs. Zstandard files averaged 65.035 MiB. The production writer retains the existing table properties. The measured compression results reflect differences in both compression and file organisation.

The partition evolution experiment added category to an existing experimental table without immediately rewriting its three historical files. Replacing August demonstrated that old and new partition specifications could coexist.

The experiment also verified that removing a category and replacing a month with an empty dataset removed stale records without changing the remaining months. The final reorganised table matched the original 16,351,581 records, and the original historical snapshot remained readable.

The live curated tables retained their monthly partitioning. All nine protected historical tags and the live curated snapshots required by Module 5B remained unchanged during the evolution experiment.

The layout supports continued monthly processing as data grows. The triple-volume benchmark established that the analyst report completed at that scale. Full historical rebuilding and monthly replacement at triple volume remain unmeasured.# ADR-002: Partition large facts by business month and favour Zstandard compression

- **Status:** Accepted
- **Date:** 2026-12-19
- **Decision owner:** Data Engineer

## Context

Adwoa frequently analyses the last 90 days of shopper activity by day and category. Finance also requires individual business months to be corrected without changing other months. Module 5B needs a stable historical reference.

The layout must balance reporting speed, storage consumption and the three-minute monthly replacement target.

I tested partition evolution and compression using 16,351,581 events covering July to September 2026. I also measured the effect of compaction on the 74-row promotion report.

## Decision

I will retain business-month partitioning for the curated event and order tables, favour Zstandard compression for event data and preserve the existing production file-size settings. I will compact fragmented tables when measured improvements justify the additional processing.

## Alternatives considered

### Alternative A: Partition by business month and category

- **How it would work:** Add category to the existing monthly partition specification. New writes would use the revised specification, while existing files would retain their original layout until rewritten.
- **Why it is attractive:** After physically reorganising the experimental table, the median 90-day all-category query fell from 1.571s to 0.883s. The 90-day Phones query fell from 1.023s to 0.488s and the one-day Phones query fell from 0.420s to 0.195s.
- **Why rejected:** Reorganisation increased the active file count from 3 to 15 and reduced the average file size from 85.053 MiB to 17.245 MiB. An earlier measurement recorded an increase in all-category query input from 233,904 to 1,151,810 bytes, while Phones query input changed very little. The three-month experiment demonstrated faster reads, but the additional files and maintenance make a full historical migration difficult to justify without further measurements.

### Alternative B: Use Snappy compression for event files

- **How it would work:** Retain monthly partitioning and write the event records using Snappy compression.
- **Why it is attractive:** Snappy is a practical alternative when processing speed matters more than storage savings. The original compression experiment recorded a faster 90-day Phones query with Snappy at 1.302s compared with 1.397s for Zstandard.
- **Why rejected:** Snappy occupied 362.772 MiB across five files. Zstandard occupied 260.140 MiB across four files and reduced write duration from 68.813s to 60.218s. Subsequent repeated reads favoured Zstandard across all three queries. The median 90-day all-category query fell from 1.417s to 1.149s, with measured input falling from 391,064 to 312,586 bytes. Both layouts returned identical results.

### Alternative C: Leave small files uncompacted

- **How it would work:** Retain the files produced by successive writes and allow queries to read them individually.
- **Why it is attractive:** This avoids additional processing, temporary storage and maintenance scheduling.
- **Why rejected:** The promotion report contained 74 rows spread across 63 active files. Compaction reduced this to one file. Median query duration fell from 0.431s to 0.106s and measured input fell from 420,168 to 6,460 bytes. Both versions returned identical results.

## Consequences

- **What this buys:** Monthly partitioning supports independent business-month replacement. Zstandard reduced storage by 28.29% in the compression experiment. Compaction reduced the promotion report's median query duration by 75.41%. Adwoa can continue filtering by date and category, while Module 5B retains access to the protected historical versions.
- **What this costs:** Monthly partitioning leaves some category queries slower than the physically reorganised layout. Compaction requires additional processing and temporary storage. Historical snapshots can retain older files after compaction, so a reduction in active file size does not immediately release the same amount of disk space.
- **What it costs the client if I am wrong:** Adwoa could wait longer for promotion analysis, storage requirements could increase and monthly corrections could exceed the three-minute deadline. August 2026 completed in 179 seconds, leaving only one second of headroom.
- **What would make me revisit this:** I would reconsider category partitioning if repeated measurements over a longer reporting period demonstrated faster queries without unacceptable file growth or slower monthly replacement. I would revisit compression and file-size settings if storage consumption or measured read performance deteriorated.

## What this survives

The curated clickstream table uses `event_month`. The original and corrected order tables use `order_month`, while the Finance audit uses `affected_order_month`. New product categories can enter the catalogue without requiring a partition redesign.

The compression experiment used a 128 MiB target output file size for both codecs. Zstandard files averaged 65.035 MiB. The production writer retains the existing table properties. The measured compression results reflect differences in both compression and file organisation.

The partition evolution experiment added category to an existing experimental table without immediately rewriting its three historical files. Replacing August demonstrated that old and new partition specifications could coexist.

The experiment also verified that removing a category and replacing a month with an empty dataset removed stale records without changing the remaining months. The final reorganised table matched the original 16,351,581 records, and the original historical snapshot remained readable.

The live curated tables retained their monthly partitioning. All nine protected historical tags and the live curated snapshots required by Module 5B remained unchanged during the evolution experiment.

The layout supports continued monthly processing as data grows. The triple-volume benchmark established that the analyst report completed at that scale. Full historical rebuilding and monthly replacement at triple volume remain unmeasured.