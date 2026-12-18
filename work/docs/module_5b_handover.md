# Module 5A historical reference for Module 5B

18 December 2026 · cohort_1 · Kloud Kart

**Decision.** Keep the reconciled 5A history as a protected reference. Start the 5B scoreboard from eligible live feed events only. The streaming job needs no mount of the 5A warehouse. The Module 5B brief asks for live activity, replay safety and daily agreement with Finance. It specifies no historical import.

**Status.** Job 10 verified nine tags and unchanged main snapshots. Job 09's JSON records the candidate as it existed before tagging. Keep it with the Job 10 apply evidence. This note records protection and the proposed use of the baseline. It does not grant access or certify live Finance agreement.

## What the historical figures mean

The historical window runs from 1 October 2024 inclusive to 1 October 2026 exclusive in UTC. The end of this window is not a filter for live files. No continuity between the historical exports and the simulator has been established. Compare periods separately.

| Activity | 5A event_type | 5B event_type | Historical events |
|---|---|---|---:|
| Views | page_view | view | 80,494,184 |
| Cart additions | cart_add | add_to_cart | 10,981,854 |
| Purchase events | purchase | purchase | 5,089,479 |

Search and wishlist activity are outside these three measures. The four category labels match. Name agreement alone does not verify product-level mapping.

| Category | Views | Cart additions | Purchase events |
|---|---:|---:|---:|
| Appliances | 9,497,966 | 1,294,568 | 599,675 |
| Fashion | 25,569,284 | 3,486,192 | 1,614,132 |
| Groceries | 14,728,714 | 2,015,878 | 939,663 |
| Phones and Accessories | 30,698,220 | 4,185,216 | 1,936,009 |

## Reconciliation

- Of 107,923,388 historical clickstream rows, 107,493,310 were accepted. The exceptions account for 429,495 verified resends and 583 out-of-window timestamps, including 113 legacy and 470 platform records.
- The 5,310,290 original order-line versions resolve to 5,089,479 current lines. Job 02 paired 220,811 November 2025 keys with the 5 January 2026 re-export by order ID and line number. Of those, 189,799 had unchanged business values and 31,012 changed only in status. Retain both exports for audit and count each resolved line once.
- Finance supplied 1,891 historical instructions. The audit records 1,884 applied, two duplicates and five unmatched for review. These instructions do not explain the order-version reduction.
- The historical counts of purchase events and corrected lines happen to match. This does not establish one-to-one correspondence or a count of distinct orders.

## Live reporting and Finance

The supplied 5B schema counts eligible event IDs by UTC minute and category. Exclude held events, including conflicting IDs and ambiguous purchases, while preserving their evidence. Count each eligible purchase once regardless of quantity. Recalculate affected windows when eligibility changes.

For the same 60-file reference set, expect 3,940 views, 581 cart additions and 126 purchase events. Compare the live database and scoreboard against those counts and check replay. These are independent feed expectations only.

For a daily Finance check, use the same business date, timezone, closing point and purchase definition on both sides. Reconcile eligible purchases to the scoreboard first. Compare with an independent Finance figure only when its unit and treatment of cancellations, returns and late activity are known. Record the difference and investigate exceptions. If Finance counts orders, obtain a reliable order linkage before claiming equality. The supplied 5B shopper table has no order_id. Without an independent comparable total, report Finance agreement as unverified.

## Protected versions

Use the tag module_5b_baseline on each lake.curated table for an authorised historical comparison. Check its ID against this list before use. Keep the 5B runtime isolated from the warehouse. Tags retain snapshot references under the checked policy but do not provide a backup or enforce access permissions.

| Table | Tagged snapshot ID |
|---|---|
| fact_clickstream_event | `5722477216298672572` |
| fact_order_line_original | `5768927378473089144` |
| fact_order_line_corrected | `8902756748379442050` |
| finance_correction_audit | `1406441178470895542` |
| dim_product | `1148888691938865054` |
| dim_promotion | `1102103681111503652` |
| source_reconciliation_counts | `1709924908344396283` |
| source_exceptions | `7101190170818128627` |
| fact_promotion_performance | `8765383268677351757` |

## Evidence

Keep the following together in the 5A evidence folder.

- `2026-12-18_114858_historical_table_verification.json`
- `2026-12-18_115624_553843_handover_reconciliation.json`
- `module_5b_baseline.json`
- `protect_5b_503bea3ea6674bc799ea969e7ad44023.json`
- `protect_5b_6be59bb853974f6eb91932dfe8ea0d35.json`

Supporting records include 5A data_findings.md (Job 02), the 5B brief, 01_streaming_schema.sql and reference_counts_2026-12-18.txt. The tag list comes from the successful Job 10 console output. The local JSON files were not independently inspected for this note.
