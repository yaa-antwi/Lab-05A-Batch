## Source schema inspection

- Dataset: development
- Cohort: cohort_1
- Scale: 0.02
- Inspection job: 00_inspect_source_schemas.py
- Result: successful
- Files inspected: 9,224
- Source groups inspected: 4

### Findings

1. Legacy and platform clickstream have different price columns,
   price units, timestamp types and column sets.
2. Order exports have two schemas. The customer_id type changes
   from int64 in older exports to string in newer exports.
3. Product reference data has one consistent schema.
4. All discovered Parquet files were successfully inspected.

### Implications

- Define explicit schemas for each source layout.
- Standardise customer identifiers before joining datasets.
- Convert clickstream prices to a common currency unit.
- Handle timestamp differences consistently.
- Preserve source lineage during standardisation.



I've inspected logs.zip and used the run:

01_profile_source_data_20261214_143715_eb099b.log

This is the run that started at 14:37:15, with its first profiling output at 14:38:29. It completed at 14:42:06.
STATUS=SUCCESS
Duration: 291.3 seconds (about 4 minutes 51 seconds)
Job 01 completed successfully. It reached the final profiling section, printed JOB 01 PROFILING STEPS COMPLETED, and recorded a successful status. This is a complete run, unlike the earlier 14:23 run that stopped during numeric profiling.
1. What the run successfully profiled
The seven source datasets were read and profiled separately.
Source dataset	Rows
Legacy clickstream	713,521
Platform clickstream	1,451,552
Legacy orders	31,961
Platform orders	74,062
Products	1,200
Promotions	74
Finance corrections	35
The two clickstream datasets and two order datasets have not been unioned or merged. The relationship checks use temporary comparisons only.
2. Important findings from the log
A. Clickstream
Legacy clickstream
- 713,521 rows across 10 files.
- Event timestamps: 1 October 2024 to 11 July 2025.
- No repeated event_id groups.
- 223,708 missing customer IDs.
- 44,708 missing product IDs and prices.
- 679,984 missing order IDs.
  
  Platform clickstream
- 1,451,552 rows across 9,188 files.
- Event timestamps: 14 July 2025 to 1 October 2026.
- 8,242 repeated event_id groups, involving 16,484 rows.
- All 8,242 groups have differing business-payload versions according to the profiler.
- 90,811 missing product IDs and prices.
- 659,427 missing app versions.
- 1,382,963 missing order IDs.
What deserves attention?

The 8,242 repeated platform event IDs are a major investigation point. The largest platform clickstream file is:

ingest_date=2026-02-16/part-00001-resend.parquet

It contains 8,242 rows, exactly matching the number of repeated event-ID groups.

That is strong evidence that the resend file is connected to the repeated IDs. However, we must not conclude yet that the repeated rows are exact duplicates or decide which version to retain. The profiler says their business payloads differ. We need to inspect the actual differences.

The missing order IDs are also worth understanding, but they are not automatically errors. Many clickstream events may not have an associated order.
B. Orders
Legacy orders
- 31,961 rows across 9 files.
- No repeated (order_id, line_no) keys.
- Order timestamps: 1 October 2024 to 1 July 2025.
- Export timestamps: 2 November 2024 to 2 July 2025.
- One order row has an order timestamp in July 2025.
Platform orders
- 74,062 rows across 16 files.
- 4,296 repeated (order_id, line_no) groups.
- 8,592 rows belong to those repeated groups.
- All 4,296 groups have differing business-payload versions.
- Order timestamps: 1 July 2025 to 30 September 2026.
- Export timestamps: 2 August 2025 to 2 October 2026.
Important investigation
The platform order data has 4,296 repeated order-line keys. This is consistent with the generator's documented re-export behaviour, but we still need to inspect the differing fields before deciding how to handle those records.

There is another important distinction in the dates:
- Platform order timestamps begin on 1 July 2025.
- Platform export timestamps begin on 2 August 2025.
- The legacy order export also contains a July 2025 order.
Therefore, we must not classify order records using 14 July as a universal boundary. The event platform transition and the order export transition are different.
C. Numeric values
The profiler successfully handled the financial decimal fields without the earlier double conversion problem.
Dataset and field	Minimum	Median	Maximum
Legacy order quantity	1	1	200
Legacy unit price (GHS)	0.00	148.99	9,349.99
Legacy discount (GHS)	0.00	0.00	31,139.65
Platform order quantity	1	1	200
Platform unit price (GHS)	0.00	133.99	9,349.99
Platform discount (GHS)	0.00	0.00	598,140.05
The maximum discounts are particularly worth investigating. They are not proof of incorrect values, but they are large enough that we should examine the associated quantities, unit prices and order-line records.
D. Products and product relationships
- The product reference contains 1,200 rows.
- No null or blank values were reported in the profiled columns.
- Product prices range from GHS 3.10 to GHS 9,349.99.
- All four source datasets reported zero non-null product IDs without a matching product reference:
  - Legacy clickstream: 0
  - Platform clickstream: 0
  - Legacy orders: 0
  - Platform orders: 0
No unmatched product references reported
This is a good result for the reference checks. It does not establish that every product-related business value is correct, only that the non-null product IDs found in those datasets have a matching product reference.
E. Promotions
- 74 promotion records.
- 74 distinct promotion codes.
- No repeated promotion codes.
- No missing or blank values.
- Discount percentages range from 10% to 40%.
- 74 distinct start values and 74 distinct end values.
The calendar has been profiled, but the job has not yet checked whether each promotion starts before it ends or whether its time window is valid. We should add that only after confirming the actual timestamp format in the supplied generator.
F. Finance corrections
35
Finance correction records
Promo discount not recorded on app orders

30
Customer complaint refunds

5
Correction amounts
- Minimum: GHS 25.50
- Median: GHS 67.00
- Maximum: GHS 372.00
Repeated correction keys
- 2 repeated order-line key groups.
- 0 groups with differing amounts or reasons.
The matching results are particularly useful:
Order dataset	Matching correction records	Unmatched correction records
Legacy orders	0	35
Platform orders	30	5
There are 28 distinct correction keys matching platform orders and 5 distinct unmatched keys.

This pattern is consistent with the generator's description: the 30 app discount corrections appear to have matching platform order lines, while the five complaint refunds may be unmatched records by design.

We should verify that relationship using the actual correction keys and reasons before treating it as established. An unmatched correction is not automatically an invalid correction.
3. What needs further investigation
These are the findings I would carry forward from this run.
Priority	Finding	What we need to establish
High	8,242 repeated platform clickstream IDs	Which fields differ between the original and resent events?
High	4,296 repeated platform order-line keys	Which fields differ, and how do the original and later exports relate?
High	Large maximum order discounts	Are the values consistent with the quantities, unit prices and source records?
High	Finance corrections	Verify the 30 matching app corrections and five unmatched complaint refunds by key and reason.
Medium	46 clickstream events in October 2026	Why are there events after the stated 30 September 2026 data end date?
Medium	July 2025 order timestamps	Reconcile the overlapping order timestamps with the different export contracts.
Medium	Missing customer, product, order and app-version values	Determine which missing values are expected for each event or source.
Medium	Promotion windows	Check valid start and end ordering after confirming the source timestamp format.
One additional point: the platform clickstream monthly profile reports 46 events in October 2026, even though the stated dataset period ends on 30 September 2026. We should inspect those records rather than silently exclude them.
4. Sloppiness check: what the successful run proves and what it does not
The run proves that:
- The code executed through all its implemented profiling functions.
- The earlier customer_id numeric-casting failure is resolved.
- The financial decimal fields were profiled successfully.
- The repeated-key comparison excluded source_file from business-payload comparisons.
- The source datasets were kept separate.
- The job completed without reporting a failure.
However, there are still coverage gaps against the original ten investigation areas:
1. File sizes: the job counts files and rows per file, but does not report physical file sizes.
2. Identifier formats: it does not profile ID patterns or unusual identifier formats.
3. Concentration: it does not investigate activity concentration by product, customer or day.
4. Clickstream-to-order relationships: it checks product references, but not the order_id references in clickstream.
5. Promotion relationships: it does not check whether promotion hero-product IDs match products.
6. Promotion windows: it counts distinct start/end values but does not validate the windows.
7. Finance repeated records: it checks repeated keys and differing amounts/reasons, but does not compare every field in the full correction record.
These are coverage limitations, not execution failures. We should not claim that all ten original investigation areas have been completed.
5. My recommendation for the next step
I would not change or clean the source data, and I would not start building the curated Iceberg tables yet.

The next step should be a focused investigation of the repeated records, starting with the platform clickstream resend and platform order re-exports.

Why start there? These are the largest unresolved findings in the profile. They could directly affect the history we eventually build and the promotion analysis we produce. If we make a decision about duplicates before understanding the differences, we risk losing valid historical information.

I suggest we investigate the clickstream resend first, using a read-only inspection of the repeated event IDs and their differing fields. We will keep the original dataset untouched and make no deduplication decision at this stage.