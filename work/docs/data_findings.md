# Data findings — Kloud Kart

## Summary

The full-history source data covers the period 1 October 2024 to 30 September 2026. The profiling and validation jobs identified large volumes of clickstream and order data, repeated export records, missing optional values, timestamp differences and Finance corrections that require careful treatment before analysis.

The source files passed the physical Parquet schema checks. Required CSV files were readable, their headers matched the expected contracts, and the tested numeric and date fields were parseable. Product IDs and promotion codes were unique.

The most important findings are:

- Platform clickstream contains 429,495 repeated event IDs. Investigation confirmed these are resend copies whose business payloads match their original events.
- Platform orders contain 220,811 repeated order-line keys. The two investigated export snapshots contain the same keys, with 31,012 status-only changes and no other business-payload changes.
- Finance supplied 1,886 promotion discount corrections matched to platform order lines, totalling GHS 347,812.51. Five customer complaint refunds, totalling GHS 1,136.00, did not match platform order lines.
- Clickstream partition dates do not always match event timestamps. The source generator uses arrival dates for partitioning, so these differences must not automatically be treated as invalid events.
- A total of 583 clickstream events fall just outside the requested history window.

These findings show why source records cannot simply be combined and counted without accounting for resends, re-exports, corrections and timestamp boundaries. No corrections or deduplication have been applied to the raw exports.

## Reconciliation

The following is the source inventory established by the full-history profiling and validation jobs. It is not yet a raw-to-curated reconciliation: curated Iceberg tables have not been demonstrated by these jobs.

| Stage | Rows | Delta | Reason |
|---|---:|---:|---|
| Legacy clickstream source | 35,338,244 | — | Source inventory |
| Platform clickstream source | 72,585,144 | — | Source inventory, including 429,495 resend copies |
| Legacy orders source | 1,594,772 | — | Source inventory |
| Platform orders source | 3,715,518 | — | Source inventory, including repeated export snapshots |
| Products reference | 1,200 | — | Source inventory |
| Promotions reference | 74 | — | Source inventory |
| Finance corrections | 1,891 | — | Source inventory, including two repeated correction keys |

The source inventory totals **112,935,643 rows** across the seven datasets. These are separate source datasets and should not be interpreted as a single count of unique business events or orders.

Important reconciliation observations:

- All 9,255 Parquet files inspected in Job 00 matched an allowed physical schema contract.
- No incomplete keys were found in the tested event, order-line or correction keys.
- Legacy clickstream had no repeated event IDs.
- Platform clickstream had 429,495 duplicate groups and 429,495 excess rows.
- Legacy orders had no repeated order-line keys.
- Platform orders had 220,811 duplicate groups and 220,811 excess rows.
- Finance corrections had two duplicate groups and two excess rows.
- Product and promotion reference keys passed uniqueness validation.

No rows have been removed or changed in the raw exports. The final curated reconciliation must account for every source row, including records excluded from analytical counts, and record the reason for each exclusion or adjustment.

## Findings, ranked by risk

### F-01: Platform clickstream resend copies — Severity: High

- **What it is:** Platform clickstream contains repeated event IDs caused by resend files. These are copies of previously received events rather than additional customer activity.
- **How I detected it:** Job 01 identified repeated event IDs. Job 02 isolated the resend file and compared each resend record against its original using the business-payload fields.
- **Scale:** 429,495 resend rows, representing 429,495 distinct event IDs. All 429,495 matched original records, and all 11 compared business-payload fields were unchanged.
- **Effect on the client's number:** Counting resend copies as new events would inflate clickstream activity by 429,495 rows. This could distort event volumes and downstream behavioural analysis.
- **What I did about it:** Confirmed the resend relationship and documented the records for deduplication during curation. Raw exports remain unchanged.
- **Residual risk:** The curated pipeline must exclude resend copies without losing the original events. The final row reconciliation must account for every excluded resend row.

### F-02: Repeated platform order exports — Severity: High

- **What it is:** Platform order-line records appear in more than one export snapshot. The same order-line key can therefore occur more than once in the source history.
- **How I detected it:** Job 01 identified repeated `(order_id, line_no)` keys. Job 02 compared the two investigated export snapshots, dated 2 December 2025 and 5 January 2026.
- **Scale:** 220,811 repeated key groups and 220,811 excess rows. The investigated snapshots each contained 220,811 rows with the same complete keys. Of the matched pairs, 189,799 were unchanged and 31,012 had status-only changes. No changes outside status were found.
- **Effect on the client's number:** Counting both snapshots as separate order lines would inflate order-line and potentially sales counts. Ignoring status changes could also misrepresent the eventual order outcome.
- **What I did about it:** Confirmed the repeated keys and status-only differences in the two investigated snapshots. No source rows were deleted or overwritten.
- **Residual risk:** The investigation covered these two snapshots, not every possible export relationship. Curation must establish a consistent treatment of repeated snapshots and status changes, preserving the latest valid status without counting the same order line twice.

### F-03: Finance promotion discount corrections — Severity: High

- **What it is:** Finance supplied corrections for promotion discounts that were not recorded on app orders, alongside a small number of customer complaint refunds.
- **How I detected it:** Job 01 profiled the correction file and matched its order-line keys against the order datasets. Job 02 investigated matched and unmatched correction keys, repeated instructions and correction amounts.
- **Scale:** 1,891 correction rows representing 1,889 distinct keys. There were 1,886 matched promotion corrections totalling GHS 347,812.51 and five unmatched customer complaint refunds totalling GHS 1,136.00. Two correction keys were repeated, but each repeated instruction had identical amount and reason.
- **Effect on the client's number:** If valid promotion corrections are ignored, reported discounts and the resulting promotion performance calculations may be understated. Applying repeated correction instructions twice would overstate discounts. The five unmatched refunds cannot safely be applied to order lines without establishing their correct relationship.
- **What I did about it:** Confirmed the matched and unmatched records, quantified the correction amounts and identified the repeated instructions. Corrections have not been applied to source orders.
- **Residual risk:** The five unmatched refunds still need an explained treatment. The two repeated instructions must not be applied twice. Corrections should be applied through an auditable process that preserves original values and records the reason for each adjustment.

### F-04: Clickstream partition dates differ from event timestamps — Severity: Medium

- **What it is:** Some clickstream records are stored in partitions whose dates differ from the event timestamps. The source files use arrival dates for partitioning, while the event timestamp records when the event occurred.
- **How I detected it:** Job 01 compared partition dates with event dates for both clickstream sources.
- **Scale:** 158,061 legacy clickstream rows and 9,678,736 platform clickstream rows had partition dates that differed from their event dates. No unrecognised partition values or missing event timestamps were reported.
- **Effect on the client's number:** Filtering or grouping only by partition date could place events in the wrong reporting period or exclude late-arriving events. This could distort daily and monthly activity figures.
- **What I did about it:** Identified and quantified the differences. The source data was left unchanged.
- **Residual risk:** The precise arrival-delay distribution has not been established. Curated reporting must distinguish event time from arrival or ingestion time and use the appropriate date for each reporting purpose.

### F-05: Clickstream events outside the requested history window — Severity: Medium

- **What it is:** Some clickstream event timestamps fall just outside the stated period of 1 October 2024 to 30 September 2026.
- **How I detected it:** Job 03 compared event timestamps with the expected history window, using 1 October 2026 as the exclusive upper boundary.
- **Scale:** 113 legacy clickstream events were dated 30 September 2024. A further 470 platform clickstream events were dated 1 October 2026. No order rows were outside the window.
- **Effect on the client's number:** Including these records in a strictly bounded two-year analysis would add activity outside the requested period. Excluding them without accounting for them would leave unexplained source rows.
- **What I did about it:** Reported the boundary records separately. No records were removed.
- **Residual risk:** Their relationship to the requested reporting period has not been established. The curated pipeline must apply an explicit window rule and account for the 583 records.

### F-06: Platform transition and pre-go-live order dates — Severity: Medium

- **What it is:** Some platform order records have order timestamps before the stated platform go-live date of 14 July 2025. Legacy clickstream purchase events also reference platform orders during the transition period.
- **How I detected it:** Job 02 matched purchase-event order references against the order datasets and compared their timestamp ranges.
- **Scale:** 77,717 legacy clickstream purchase-event rows matched platform orders dated 1–11 July 2025. Platform orders begin on 1 July 2025, before the stated 14 July go-live date.
- **Effect on the client's number:** Treating all pre-go-live records as invalid could remove legitimate transition-period activity. Combining overlapping records without a clear source rule could also lead to double counting.
- **What I did about it:** Identified the overlap and recorded the dates and matching counts. No records were removed.
- **Residual risk:** The reason for the overlap has not been established. The curated pipeline needs a documented transition rule before these records are included in final business totals.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| Missing clickstream `order_id` values | A large proportion of clickstream records do not reference an order. | Many events, such as page views, searches and cart activity, do not need an order ID. Missing values must be interpreted by event type rather than treated as universal failures. |
| Missing clickstream `product_id` and price values | Some event records have no product or price. | Not every event is product-specific or requires a price. These values are meaningful only for the relevant event types. |
| Missing order `promo_code` values | Most order lines have no promotion code. | An order without a promotion is not automatically invalid. Promotion analysis should use the records with promotion codes and the correction evidence. |
| Discounts greater than unit price | Some order-line discounts exceed the price of one unit. | The order line can contain multiple units. The investigated records did not have discounts greater than the extended line value (quantity multiplied by unit price). |
| Zero-price order lines | Some order lines have a unit price of zero. | All observed zero-price lines were marked `FREEGIFT`; no zero-price lines without that marker were found. |
| Legacy clickstream partition and event months differ | A record may appear in a folder for a different month from its event timestamp. | The legacy files are grouped by arrival month, not necessarily event month. A difference can therefore represent a late-arriving event. |
| Platform clickstream repeated event IDs | Repeated IDs could indicate duplicated customer activity. | The 429,495 resend records matched their originals across all 11 compared business-payload fields. They should be treated as resend copies, not new events. |
| Platform order-line keys repeat | Repeated order lines could indicate duplicate sales. | The two investigated export snapshots contained the same keys, with only status changes in some records. They are repeated snapshots, not evidence of additional sales. |
| Finance correction keys repeat | Repeated correction instructions could cause duplicate adjustments. | The two repeated keys had identical amounts and reasons. They are repeated instructions, not two different corrections. They must still only be applied once. |

## Could not verify

- Whether the 583 clickstream boundary records should be included in any particular business reporting period.
- The complete arrival-delay distribution behind the clickstream partition and event-date differences.
- The full export history and latest-status treatment for all platform order-line snapshots beyond the two investigated exports.
- The correct order-line relationship for the five unmatched customer complaint refunds.
- The reason for the July 2025 overlap between legacy clickstream purchase events and platform orders, and for platform orders dated before the official go-live.
- Whether every order using a promotion code falls within that promotion's active window.
- Whether all raw source rows have been accounted for in curated Iceberg tables. The profiling and validation jobs did not build or reconcile those tables.
- Whether the full rebuild target of under 20 minutes and monthly reprocessing target of under 3 minutes have been achieved.
- Whether Spark provides a performance advantage over the constrained Pandas baseline at the current data volume or projected growth. This requires measured runs under the supplied container limits and supporting execution evidence.

**Evidence base:** Full-history execution of Jobs 00, 01, 02 and 03 on cohort 1, 15 December 2026. Development-dataset results are not used as full-history findings.