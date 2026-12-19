# Module 5A to Module 5B handover

**Project:** Kloud Kart History and Promotions  
**Cohort:** cohort_1  
**Date:** 19 December 2026  
**Historical coverage:** 1 October 2024 to 30 September 2026  
**Status:** Historical reconciliation completed and nine table snapshots protected

## 1. Purpose

Module 5A provides a reconciled historical foundation for Kloud Kart's reporting. Module 5B introduces the live shopper activity pipeline.

The historical tables allow Adwoa to compare live shopping activity with previous trading periods without repeatedly reading and cleaning the original exports.

The live pipeline should process eligible incoming events independently. Historical records must remain available for comparison without being counted again as new shopper activity.

The historical baseline has been reconciled and protected. Approval for any additional integration with the live warehouse remains a separate decision.

## 2. Historical coverage

The curated history covers two years of shopper activity, order exports, product information, promotions and Finance corrections.

| Property | Value |
|---|---|
| Cohort | cohort_1 |
| Start of history, inclusive | 2024-10-01 00:00:00 UTC |
| End of history, exclusive | 2026-10-01 00:00:00 UTC |
| Historical business months | 24 |
| Products | 1,200 |
| Product categories | 4 |
| Promotions | 74 |
| Accepted shopper events | 107,493,310 |
| Current order lines | 5,089,479 |
| Protected tables | 9 |

The historical boundary defines the records included in Module 5A.

The live feed can use a separate simulation clock. Its relationship with the historical dates must be established before combining the two datasets.

Module 5B should therefore avoid discarding incoming events solely because their timestamps fall within the historical reporting period.

## 3. Curated tables

The historical tables are stored in the `lake.curated` namespace.

| Table | Record level | Purpose |
|---|---|---|
| `fact_clickstream_event` | One accepted shopper event | Historical views, cart additions, purchases, searches and wishlist activity. |
| `fact_order_line_original` | One exported order-line version | Preserves the original order history and subsequent exports for audit. |
| `fact_order_line_corrected` | One resolved current order line | Provides order status, corrected discounts and sales calculations. |
| `finance_correction_audit` | One Finance instruction | Explains whether a correction was applied, duplicated or unmatched. |
| `dim_product` | One product | Provides product information and category classification. |
| `dim_promotion` | One promotion | Defines promotion codes, categories and reporting windows. |
| `source_reconciliation_counts` | One source, outcome and business-month grouping | Accounts for records received and their processing outcomes. |
| `source_exceptions` | One excluded source record | Retains records excluded from the accepted historical population. |
| `fact_promotion_performance` | One promotion | Provides historical promotion results and ordinary-period comparisons. |

Module 5B can use the accepted historical shopper events and product classifications for authorised historical comparisons.

The original order versions and Finance audit remain available when a reported figure requires investigation.

Reading all original order versions as current sales would count some order lines more than once.

## 4. Historical reconciliation

### Shopper events

The historical exports contained 107,923,388 shopper records across the legacy and replacement storefronts.

| Processing outcome | Records |
|---|---:|
| Legacy shopper records received | 35,338,244 |
| Platform shopper records received | 72,585,144 |
| Total received | 107,923,388 |
| Verified duplicate resends | 429,495 |
| Timestamps outside the historical window | 583 |
| Accepted historical events | 107,493,310 |
| Unaccounted records | 0 |

The 583 records outside the reporting window consisted of 113 legacy records and 470 platform records.

Verified resends were excluded from the accepted event population. The excluded records remain available for investigation.

This distinction matters when comparing historical event volumes with the live pipeline. Replaying an incoming file must not increase the number of eligible shopper events.

### Order history

| Processing outcome | Records |
|---|---:|
| Original order-line export versions | 5,310,290 |
| Additional historical versions resolved | 220,811 |
| Current order lines | 5,089,479 |

The November 2025 order export was subsequently re-exported on 5 January 2026.

Matching the exports using order identifiers and line numbers identified 220,811 repeated order-line keys.

Of these, 189,799 retained their original business values and 31,012 changed only in status.

Both versions remain available in the original order history. The corrected order table contains one resolved version of each current order line.

### Finance corrections

Finance supplied 1,891 correction instructions.

| Outcome | Instructions |
|---|---:|
| Applied | 1,884 |
| Duplicate | 2 |
| Unmatched | 5 |
| Total | 1,891 |
| Unaccounted instructions | 0 |

Each applicable correction was applied once.

The five unmatched instructions remain available for Finance review. Applying them without a matching order line would introduce unsupported changes to reported sales.

The Finance corrections are independent of the reduction caused by resolving historical order-line versions.

## 5. Shared shopper activity definitions

The historical and live pipelines use different names for some shopper activities.

The following mapping preserves a common interpretation when comparing the two periods.

| Business measure | Module 5A event type | Module 5B event type | Historical count |
|---|---|---|---:|
| Product views | `page_view` | `view` | 80,494,184 |
| Cart additions | `cart_add` | `add_to_cart` | 10,981,854 |
| Purchase events | `purchase` | `purchase` | 5,089,479 |

The historical dataset also contains 6,724,478 search events and 4,203,315 wishlist events.

These activities remain part of the historical clickstream but fall outside the three live scoreboard measures.

### Product views

Count each eligible event representing a product view.

Repeated views by the same shopper can represent separate interactions. They should remain separate when their event identities are distinct.

### Cart additions

Count each eligible event representing an addition to a shopping cart.

A cart addition measures an interaction. The number of units added is a separate business measure.

### Purchase events

Count each eligible purchase event once, regardless of the quantity associated with that event.

A purchase event, an order line and a distinct customer order represent different business measures.

The historical purchase-event count and current order-line count both equal 5,089,479. This numerical agreement does not establish a one-to-one relationship between the two populations.

An independent relationship between the records would be required before treating those measures as interchangeable.

## 6. Historical category reference

The historical product catalogue contains four categories.

| Category | Products | Views | Cart additions | Purchase events |
|---|---:|---:|---:|---:|
| Appliances | 216 | 9,497,966 | 1,294,568 | 599,675 |
| Fashion | 288 | 25,569,284 | 3,486,192 | 1,614,132 |
| Groceries | 288 | 14,728,714 | 2,015,878 | 939,663 |
| Phones and Accessories | 408 | 30,698,220 | 4,185,216 | 1,936,009 |
| **Total** | **1,200** | **80,494,184** | **10,981,854** | **5,089,479** |

Phones and Accessories recorded the highest historical activity across all three measures.

Its historical purchase-event volume was 1,936,009, compared with 599,675 for Appliances.

These totals provide historical context when interpreting category performance. Comparisons with live activity should use equivalent reporting windows, weekdays and trading conditions.

### Category changes

The historical category names agree with the four category labels supplied for the live scoreboard.

Matching category names alone does not establish that every product has the same classification in both systems.

If the product catalogue expands, new categories should be identified through the incoming data and reviewed against the product catalogue.

Existing historical category assignments should remain reproducible. Introducing a new category must not silently reclassify historical results.

## 7. Historical and live data boundaries

The live scoreboard should begin with eligible events received through the live shopper feed.

The historical baseline should remain separate.

| Operation | Expected behaviour |
|---|---|
| Start the live pipeline | Process incoming eligible events without loading historical counts into the live scoreboard. |
| Restart the live pipeline | Resume processing without counting previously accepted events again. |
| Replay an incoming file | Preserve the existing eligible event totals when the contents are unchanged. |
| Receive a late event | Update the affected reporting window according to the live processing rules. |
| Receive a conflicting event identifier | Hold the affected event for investigation and prevent unsupported counts. |
| Receive an ambiguous purchase | Exclude it from eligible purchase totals until its status is resolved. |
| Compare historical and live activity | Read the protected historical version and compare equivalent reporting periods. |
| Rebuild historical reporting tables | Preserve the approved historical reference used by Module 5B. |

The live pipeline does not require write access to the historical warehouse.

Where the live requirement is limited to processing incoming events, it can operate independently without mounting the historical warehouse.

This separation prevents failures, replays and corrections in the live pipeline from modifying the accepted historical baseline.

## 8. Duplicate handling and replay safety

The historical investigation identified 429,495 verified shopper-event resends.

Counting these records again would have overstated shopper activity and affected conversion calculations.

The live pipeline must distinguish repeated delivery of the same event from genuine repeated customer activity.

| Incoming condition | Expected treatment |
|---|---|
| Previously unseen eligible event | Accept and count once. |
| Existing event identifier with identical business values | Treat as a replay and retain the existing count. |
| Existing event identifier with conflicting business values | Investigate the conflict and correct any affected totals. |
| Separate event identifiers representing separate interactions | Retain each eligible interaction. |
| Purchase with unresolved identity | Hold until the ambiguity is resolved. |

When an event's eligibility changes, the affected reporting window must be recalculated or adjusted consistently.

Restarting the live pipeline must preserve the information required to recognise previously processed events.

Temporary Spark caches used during historical processing cannot provide this protection because they are released when the application finishes.

## 9. Reporting time and business boundaries

Module 5A uses UTC as its common reporting time reference after normalising the source timestamps.

Historical business-month assignments are derived from the normalised business timestamps.

The live scoreboard should group eligible shopper activity by the event's reporting minute and category using the agreed time reference.

Arrival time remains useful for measuring delivery delays and processing latency.

For example, a purchase occurring at 10:59:58 and arriving at 11:00:04 belongs to the 10:59 activity window when reporting by event time.

Using arrival time for that purchase would move the interaction into a different minute.

Historical and live comparisons should therefore agree on the following.

- Business timezone.
- Start and end of each reporting period.
- Event-time interpretation.
- Treatment of late records.
- Treatment of duplicate and conflicting records.
- Treatment of corrections received after a reporting period closes.

Use inclusive start times and exclusive end times to prevent records at a shared boundary from entering two consecutive reporting periods.

## 10. Finance reconciliation

The historical correction exercise demonstrated that shopper activity and financial reporting can produce different business totals even when both have been processed correctly.

### Historical financial impact

| Measure | Before correction (GHS) | After correction (GHS) | Change (GHS) |
|---|---:|---:|---:|
| All 1,884 corrected order lines | 1,390,310.15 | 1,042,727.64 | -347,582.51 |
| Non-cancelled historical sales | 6,008,362,151.75 | 6,008,025,112.19 | -337,039.56 |
| Promotion FS2603A | 2,731,858.69 | 2,394,819.13 | -337,039.56 |

The correction affected one of the 74 reported promotions.

The difference between the adjustment across all corrected lines and the adjustment to reported historical sales arises from the exclusion of cancelled lines.

The historical reporting definition includes pending and returned order lines. Consequently, these sales figures should not be presented as settled cash receipts or profit.

### Daily reconciliation for Module 5B

Before comparing live purchase totals with Finance, establish whether both sides count the same business activity.

| Measure | What it counts |
|---|---|
| Purchase events | Eligible shopper events representing purchases. |
| Order lines | Individual products or lines associated with orders. |
| Distinct orders | Unique order identifiers. |
| Units purchased | Quantities across eligible purchase records. |
| Sales after discounts | Monetary values after the applicable discounts. |

The supplied live shopper schema does not contain an order identifier that establishes a direct relationship between purchase events and distinct Finance orders.

Daily reconciliation should therefore follow these steps.

1. Confirm the reporting date, timezone and closing time.
2. Calculate eligible purchase events for the reporting period.
3. Confirm that the live scoreboard agrees with the eligible event population.
4. Obtain an independently supplied Finance total.
5. Confirm that both totals use the same counting unit and reporting rules.
6. Calculate and investigate the difference.
7. Account for late records, duplicates, conflicting events, cancellations and returns where applicable.
8. Record unresolved differences for review.

If Finance supplies distinct orders while the scoreboard counts purchase events, obtain a reliable order relationship before declaring agreement.

Where an independent comparable Finance total is unavailable, record Finance reconciliation as unverified.

## 11. Initial live-feed comparison

The initial reference set of 60 live feed files produced the following expected shopper activity.

| Measure | Expected events |
|---|---:|
| Views | 3,940 |
| Cart additions | 581 |
| Purchase events | 126 |
| **Total** | **4,647** |

These values apply to the same reference set and its eligibility rules.

The live scoreboard should reproduce the expected counts when processing that set. Replaying the same files should leave the eligible totals unchanged.

The reference set provides a controlled check of event processing and replay behaviour.

It does not establish independent agreement with Finance or define expected totals for future live files.

## 12. Protected historical versions

The reconciled historical baseline is protected using the Iceberg tag `module_5b_baseline` on each of the nine curated tables.

Each tag identifies the historical snapshot selected for Module 5B.

| Table | Protected snapshot ID |
|---|---|
| `fact_clickstream_event` | `5722477216298672572` |
| `fact_order_line_original` | `5768927378473089144` |
| `fact_order_line_corrected` | `8902756748379442050` |
| `finance_correction_audit` | `1406441178470895542` |
| `dim_product` | `1148888691938865054` |
| `dim_promotion` | `1102103681111503652` |
| `source_reconciliation_counts` | `1709924908344396283` |
| `source_exceptions` | `7101190170818128627` |
| `fact_promotion_performance` | `8765383268677351757` |

All nine references were verified when the baseline was protected.

The tag creation process preserved the current table snapshots. Subsequent maintenance can advance the current table version while leaving the historical reference unchanged.

An Iceberg tag retains a reference to a snapshot under the configured retention policy. It does not provide an independent backup or enforce read-only permissions.

The underlying warehouse and its referenced data files must remain available.

### Reading the protected history

An authorised historical comparison should explicitly select the protected version.

For example, the following query retrieves the historical shopper activity used for comparison.

```sql
SELECT
    category,
    SUM(
        CASE WHEN event_type = 'page_view'
        THEN 1 ELSE 0 END
    ) AS views,
    SUM(
        CASE WHEN event_type = 'cart_add'
        THEN 1 ELSE 0 END
    ) AS cart_additions,
    SUM(
        CASE WHEN event_type = 'purchase'
        THEN 1 ELSE 0 END
    ) AS purchase_events
FROM lake.curated.fact_clickstream_event
VERSION AS OF 'module_5b_baseline'
GROUP BY category
ORDER BY category;
```

The protected version can also be read using its recorded snapshot identifier.

```sql
SELECT COUNT(*) AS historical_events
FROM lake.curated.fact_clickstream_event
VERSION AS OF 5722477216298672572;
```

The expected historical count is 107,493,310 accepted events.

When combining multiple historical tables, select the protected version of every participating table.

Reading a protected event table alongside an independently updated product or order table could produce a comparison assembled from different historical versions.

## 13. File layout and historical access

The historical event and order tables use business-month partitioning to support date-restricted reporting and monthly reprocessing.

A historical comparison covering a limited reporting period should filter by the applicable business months and timestamps.

This allows the query engine to eliminate irrelevant partitions before applying the precise reporting window.

The partition evolution experiment compared the existing monthly layout with an additional category-based layout.

Changing partition metadata alone left the measured input unchanged for the existing files.

Physically reorganising the data produced the following results.

| Query | Monthly layout, median input bytes | Reorganised layout, median input bytes |
|---|---:|---:|
| One day, Phones and Accessories | 78,330 | 78,286 |
| Ninety days, Phones and Accessories | 233,904 | 234,614 |
| Ninety days, all categories | 233,904 | 1,151,810 |

The category-based layout provided little improvement for the measured category queries and increased the input reported for the ninety-day query covering all categories.

I retained the monthly layout because it supports the existing reprocessing boundary and avoids creating additional category partitions without a demonstrated benefit.

If the product catalogue grows or the historical query pattern changes substantially, repeat the layout comparison before changing the partition specification.

The live pipeline can maintain its own minute-level reporting structure independently of the historical storage layout.

## 14. Maintenance and recovery responsibilities

Historical maintenance must preserve the versions required for comparison.

| Operation | Required safeguard |
|---|---|
| Full historical rebuild | Preserve existing protected tags and verify the resulting publication. |
| Monthly reprocessing | Replace only the intended business month and recalculate affected promotion results. |
| File compaction | Confirm that the logical records remain consistent and the protected snapshots remain accessible. |
| Snapshot expiration | Preserve protected references and their required snapshots. |
| Orphan-file removal | Preview candidates and confirm that retained table versions do not reference them. |
| Schema evolution | Check compatibility with historical and downstream consumers. |
| Partition evolution | Measure the effect on existing query patterns before reorganising historical data. |
| Interrupted publication | Inspect current snapshots and restore the last verified state before resuming normal reporting. |

### Publication safety

The historical pipeline uses cooperative reader and writer locks to prevent conflicting operations on the shared Docker volume.

A writer acquires exclusive access before publishing changes. Competing guarded operations are rejected immediately when the required access is unavailable.

The pipeline records the original snapshots before publication and checks the expected table version before each write.

If a publication is interrupted, the unresolved publication record prevents normal guarded operations from continuing until recovery has been completed.

Readers that bypass the guard must independently establish that the selected table versions form a consistent publication.

For repeatable historical comparisons, the protected snapshots provide a stable reference even when the current reporting tables change.

### Temporary data and application restarts

The historical pipeline temporarily persists selected intermediate datasets during processing.

These intermediate datasets support validation, reconciliation and publication within the same application.

The pipeline attempts to release the persisted DataFrames before stopping the Spark session.

Module 5B must not depend on these temporary datasets for historical access, restart recovery or duplicate detection.

The committed historical tables and their protected snapshot references provide the durable historical state.

The live pipeline must maintain its own durable processing state so that restarting the application does not count previously accepted events again.

## 15. Outstanding decisions and limitations

The following matters require confirmation before extending the integration between historical and live reporting.

| Outstanding matter | Required decision |
|---|---|
| Historical and live date overlap | Establish whether the two sources contain overlapping business events before combining them. |
| Finance purchase definition | Confirm whether Finance counts events, order lines, distinct orders or another measure. |
| Live order linkage | Establish a reliable relationship between live purchase events and Finance orders where order-level reconciliation is required. |
| Product classification | Confirm that product identifiers and category assignments correspond across both systems. |
| Five unmatched historical corrections | Obtain clarification from Finance before applying any additional adjustment. |
| Future catalogue changes | Agree how new products and categories should be represented without silently changing historical comparisons. |
| Historical baseline replacement | Review and approve any proposed replacement before changing the protected reference. |

Until these matters are resolved, the historical baseline supports reproducible historical comparisons while the live scoreboard reports eligible incoming activity independently.

## 16. Handover acceptance

The historical preparation completed the following checks.

- All 107,923,388 incoming shopper records are accounted for.
- All 5,310,290 original order-line versions are retained.
- The reduction to 5,089,479 current order lines is explained.
- All 1,891 Finance instructions have an assigned outcome.
- Historical shopper activity reconciles across the four product categories.
- All 74 promotions have calculated historical results.
- All nine curated tables have protected historical references.
- The protected references remained stable during the verified maintenance and compression exercises.
- The historical and live activity definitions have been mapped.
- The limitations affecting Finance reconciliation have been identified.

Module 5B can use this historical reference for authorised comparisons without rebuilding the two-year history.

Live processing, replay safety, latency and independent daily Finance agreement remain responsibilities of the live pipeline.