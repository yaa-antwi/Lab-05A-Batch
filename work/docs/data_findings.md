# Data findings — Kloud Kart

## Summary

The data profiling and reconciliation exercise examined Kloud Kart's complete historical dataset covering 1 October 2024 to 30 September 2026, a period of 730 days.

The source inventory contained:

| Source | Rows | Files |
|---|---:|---:|
| Legacy clickstream | 35,338,244 | 30 |
| Platform clickstream | 72,585,144 | 9,199 |
| Legacy orders | 1,594,772 | 9 |
| Platform orders | 3,715,518 | 16 |
| Products | 1,200 | 1 |
| Promotions | 74 | 1 |
| Finance corrections | 1,891 | 1 |

The profiling identified repeated platform clickstream deliveries, clickstream records outside the reporting period, duplicate Finance instructions, unmatched Finance instructions and missing optional attributes.

Repeated order-line keys were also identified, but investigation established that these represent successive order export versions rather than invalid duplicate transactions.

The main findings and their business implications are:

- **Clickstream resend deliveries:** 429,495 repeated deliveries were confirmed against their original events and excluded from the curated event fact.
- **Reporting-period exceptions:** 583 clickstream records fell outside the defined history window and were excluded from the curated event fact.
- **Finance correction duplicates:** Two duplicate instructions were prevented from being applied as additional corrections.
- **Unmatched Finance instructions:** Five instructions could not be matched to platform current order lines and were retained as unmatched audit outcomes.
- **Missing optional attributes:** Null values were identified in clickstream and order fields. These affect some analytical relationships but are not automatically invalid records.

The successful full-history pipeline accounted for all 112,235,569 rows across the five transactional sources. It produced nine curated Iceberg tables, all of which passed expected-versus-actual row-count read-back checks.

The full rebuild completed successfully in 1,141.0 seconds, approximately 19 minutes and 1 second, meeting the client's requirement of less than 20 minutes.

## Reconciliation

The reconciliation process assigned outcomes to every row in the five transactional sources. The raw source totals were compared with the corresponding accounted row totals.

| Stage | Rows | Delta | Reason |
|---|---:|---:|---|
| Legacy clickstream | 35,338,244 | 0 | All rows accounted for |
| Platform clickstream | 72,585,144 | 0 | All rows accounted for |
| Legacy orders | 1,594,772 | 0 | All rows accounted for |
| Platform orders | 3,715,518 | 0 | All rows accounted for |
| Finance corrections | 1,891 | 0 | All instructions accounted for |
| **Total** | **112,235,569** | **0** | **Complete transactional source reconciliation** |

### Clickstream reconciliation

| Outcome | Rows |
|---|---:|
| Legacy accepted events | 35,338,131 |
| Legacy outside history window | 113 |
| Platform accepted events | 72,155,179 |
| Platform duplicate resends | 429,495 |
| Platform outside history window | 470 |
| **Total raw clickstream rows** | **107,923,388** |
| **Accepted curated events** | **107,493,310** |
| **Excluded records** | **430,078** |

The reconciliation balances:

107,493,310 + 429,495 + 113 + 470 = 107,923,388.

The resend investigation matched all 429,495 resend records to their original events. The check returned:

- Joined resend records: 429,495.
- Distinct resend IDs: 429,495.
- Records without an original: 0.
- Records with differing payloads: 0.

The 430,078 excluded records were retained in the exception output. The accepted 107,493,310 events were written to `fact_clickstream_event`.

### Order reconciliation

| Measure | Rows |
|---|---:|
| Legacy order exports | 1,594,772 |
| Platform order exports | 3,715,518 |
| Total order-export history | 5,310,290 |
| Current order lines | 5,089,479 |
| Superseded export versions | 220,811 |
| Cross-system order-line overlap | 0 |

The complete order history contains 5,310,290 records. The current order representation contains 5,089,479 lines, with 220,811 earlier export versions classified as superseded.

The original export history was retained in `fact_order_line_original`, while the derived current order lines were written to `fact_order_line_corrected`.

### Finance reconciliation

| Outcome | Instructions |
|---|---:|
| Applied | 1,884 |
| Unmatched | 5 |
| Duplicate | 2 |
| **Total** | **1,891** |

All 1,891 Finance instructions received an outcome. The applied corrections were represented in the corrected order data, while unmatched and duplicate instructions remained distinguishable in the Finance audit.

### Curated table reconciliation

The successful Job 04 execution wrote nine Iceberg tables and compared the expected row counts with counts read back from the tables.

| Curated table | Expected rows | Read-back rows | Difference |
|---|---:|---:|---:|
| fact_clickstream_event | 107,493,310 | 107,493,310 | 0 |
| fact_order_line_original | 5,310,290 | 5,310,290 | 0 |
| fact_order_line_corrected | 5,089,479 | 5,089,479 | 0 |
| finance_correction_audit | 1,891 | 1,891 | 0 |
| dim_product | 1,200 | 1,200 | 0 |
| dim_promotion | 74 | 74 | 0 |
| source_reconciliation_counts | 56 | 56 | 0 |
| source_exceptions | 430,078 | 430,078 | 0 |
| fact_promotion_performance | 74 | 74 | 0 |

All nine tables passed their row-count read-back checks.

## Findings, ranked by risk

### F-01: Duplicate platform clickstream deliveries — Severity: High

- **What it is:**

  The platform clickstream source contains 429,495 repeated event deliveries. These records share event identifiers with previously delivered events and represent resend copies rather than additional customer activity.

- **How I detected it:**

  Job 03 identified 429,495 excess rows in duplicate `event_id` groups in the platform clickstream source.

  The Job 02 investigation compared resend records against their original events using 11 business-payload fields.

  Job 04 subsequently confirmed:
  - 429,495 resend records joined to originals.
  - 429,495 distinct resend IDs.
  - Zero resend records without originals.
  - Zero payload differences.

- **Scale:**

  429,495 records out of 72,585,144 platform clickstream rows, approximately 0.59% of the platform source.

- **Effect on the client's number:**

  Counting resend copies as independent events would inflate customer activity volumes.

  This could overstate event counts used in promotion-performance analysis and distort comparisons between promotional and ordinary periods.

- **What I did about it:**

  Identified resend copies were excluded from `fact_clickstream_event`.

  Their records were retained in source reconciliation and the exception output, with the duplicate-resend outcome preserved.

  The accepted platform event count was 72,155,179.

- **Residual risk:**

  The treatment relies on reliable event identifiers and payload comparison. The identified resend records matched their originals across all 11 compared business-payload fields.

### F-02: Unmatched Finance correction instructions — Severity: Medium

- **What it is:**

  Five Finance correction instructions could not be matched to a corresponding platform current order line.

- **How I detected it:**

  Job 03 profiled the Finance correction source and its order-line keys.

  Job 04 matched the correction instructions against platform current order-line keys and classified their outcomes.

- **Scale:**

  Five unmatched instructions out of 1,891 Finance correction records, approximately 0.26%.

- **Effect on the client's number:**

  Applying a correction to an incorrect order line could misstate discounts and net revenue.

  Silently dropping unmatched instructions would also weaken Finance's ability to account for every correction request.

- **What I did about it:**

  Unmatched instructions were not applied to unrelated order lines.

  They were retained in `finance_correction_audit` with an unmatched outcome.

- **Residual risk:**

  The five instructions do not affect corrected order values. Their unmatched outcomes remain visible in the audit rather than being silently discarded.

### F-03: Duplicate Finance correction instructions — Severity: Medium

- **What it is:**

  Two Finance correction instructions were classified as duplicates.

- **How I detected it:**

  Job 03 identified two excess rows across repeated Finance correction order-line keys.

  Job 04 classified two instructions as duplicate outcomes during correction processing.

- **Scale:**

  Two duplicate instructions out of 1,891 Finance correction records, approximately 0.11%.

- **Effect on the client's number:**

  Applying the same correction more than once could incorrectly change the corrected discount and net revenue.

- **What I did about it:**

  Duplicate instructions were separated from applied corrections.

  Only 1,884 instructions were applied. The two duplicate instructions remained represented in the Finance audit.

- **Residual risk:**

  The duplicate instructions were not applied as additional financial adjustments. Their outcomes remain separately identifiable in the audit records.

### F-04: Clickstream records outside the reporting period — Severity: Low

- **What it is:**

  A small number of clickstream records have business timestamps outside the defined reporting period of 1 October 2024 to 30 September 2026.

- **How I detected it:**

  Job 03 profiled timestamp ranges for both clickstream sources and identified records outside the history boundaries.

  Job 04 classified these records using the configured history window.

- **Scale:**

  - Legacy clickstream: 113 records.
  - Platform clickstream: 470 records.
  - Total: 583 records.

  These represent approximately 0.00054% of all clickstream records.

- **Effect on the client's number:**

  Including these events could introduce activity outside the agreed reporting period and distort date-based historical comparisons.

  This is particularly relevant to promotion-performance calculations, which depend on defined reporting dates and comparison windows.

- **What I did about it:**

  The 583 records were excluded from the accepted event fact and retained with an outside-history-window outcome in reconciliation and exception records.

- **Residual risk:**

  These records remain outside the client's agreed reporting boundary. Their exclusion is a reporting-period decision rather than proof that the underlying events are invalid.

### F-05: Missing optional clickstream and order attributes — Severity: Low

- **What it is:**

  Source profiling identified null values in several clickstream and order attributes.

  | Source | Attribute | Null rows |
  |---|---|---:|
  | Legacy clickstream | customer_id | 11,048,623 |
  | Legacy clickstream | product_id | 2,210,237 |
  | Legacy clickstream | order_id | 33,665,755 |
  | Platform clickstream | product_id | 4,541,088 |
  | Platform clickstream | order_id | 69,147,743 |
  | Platform clickstream | app_version | 32,835,744 |
  | Legacy orders | promo_code | 1,494,195 |
  | Platform orders | promo_code | 3,462,819 |

- **How I detected it:**

  Job 03 calculated null counts for the profiled source attributes.

- **Scale:**

  The null counts are shown in the profiling results above. They are not automatically invalid records because the attributes are not required for every type of event or order.

- **Effect on the client's number:**

  Missing customer, product or order references can limit the ability to associate events with customers, products or transactions.

  Missing promotion codes limit direct promotion attribution from the order field.

  However, treating every null as a defective record would incorrectly remove legitimate customer activity and non-promotional orders.

- **What I did about it:**

  The pipeline did not apply blanket null-row deletion.

  It retained the source records and used the available valid product references for category association where applicable. Products and promotions were also maintained as separate curated reference tables.

- **Residual risk:**

  Records with missing attributes cannot support every type of customer, product or promotion analysis. Their analytical limitations must be respected when interpreting results.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| Repeated platform order-line keys | Job 03 found 220,811 excess rows in repeated order-line key groups. | The same order line can appear in successive exports as its status or values change. These are historical versions, not automatically invalid transactions. |
| Difference between original and current order counts | Original order history contains 5,310,290 rows, while current order lines contain 5,089,479. | The difference of 220,811 represents superseded export versions. The original table preserves history, while the current table represents the latest order-line state. |
| Platform clickstream resend IDs | The same event identifiers appear more than once. | All 429,495 identified resend records matched their originals across the 11 compared business-payload fields. They are duplicate deliveries, not new events. |
| Null order_id values in clickstream | Many clickstream records have no order reference. | Not every customer interaction generates or relates to an order. A null order reference does not automatically make an event invalid. |
| Null product_id values in clickstream | Some events cannot be associated with a specific product. | Not every event necessarily represents a product interaction. Removing all such records would discard legitimate customer activity. |
| Null promo_code values in orders | Many order lines do not have a promotion code. | An order without an applied promotion is legitimate. A missing promotion code does not automatically indicate a defective order. |
| Legacy and platform order-line populations have no overlapping keys | The two source systems contain separate order-line populations. | Job 04 found zero cross-system order-line overlap. The migration did not produce overlapping order-line keys in the examined data. |
| Events outside the reporting window | Their timestamps fall outside the defined history dates. | They are excluded to enforce the agreed reporting boundary. Being outside the reporting window does not automatically make a source event invalid. |

## Could not verify

The profiling and reconciliation evidence establishes the source inventories, null distributions, duplicate-key observations, resend matching, order-version treatment, Finance outcomes, timestamp exclusions and raw-to-curated row accounting.

The nine curated tables passed expected-versus-actual row-count read-back checks. These checks establish that the written tables contain the expected numbers of rows; they are not a substitute for independently recomputing every financial value or promotion-performance metric.

The promotion-performance output contains 74 rows, matching the 74 promotion reference records. Its row count confirms population coverage but does not independently prove the accuracy of every calculated metric.

No additional source-level data-quality defects were established by the profiling and reconciliation logs used for this report.