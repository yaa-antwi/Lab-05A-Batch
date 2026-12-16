Generate the complete implementation for:

`work/jobs/03_apply_finance_corrections.py`

Purpose:
Apply Finance corrections to Kloud Kart historical records while preserving traceability and historical values.

Requirements:

1. Inspect the actual Finance correction source and its schema.
2. Identify the correction key and the correct relationship to the original order-line records.
3. Preserve original values, corrected values, correction reason and relevant timestamps.
4. Handle duplicate corrections, awkward records, unmatched corrections and invalid corrections explicitly.
5. Make correction application idempotent: rerunning the same correction must not apply it twice.
6. Ensure correction logic is shared with the monthly rebuilding process used by `02_build_curated_tables.py` and `05_reprocess_month.py`.
7. Do not create a separate correction implementation that produces different results from the full rebuild.
8. Use Iceberg operations appropriate to the supplied environment.
9. Preserve the ability to inspect historical table versions and demonstrate before-and-after correction values.
10. Validate correction counts and monetary totals.
11. Record correction outcomes, rejected records and unmatched records.
12. Never invent Finance correction rules or silently discard awkward records.

Inspect the actual correction file, source schemas and existing pipeline design before coding.

Explain the implementation and provide the complete file. Identify which results require actual execution.

Generate the complete implementation for:

`work/jobs/04_build_promotion_performance.py`

Purpose:
Build a curated promotion-performance output for Kloud Kart.

Business objective:
Help Nana Adjei evaluate whether promotions are delivering worthwhile commercial outcomes.

Requirements:

1. Inspect the supplied promotion calendar and actual clickstream and order data.
2. Inspect `analyst_promo_report.py` to understand Adwoa's original calculations.
3. Distinguish customer engagement from actual purchases and orders.
4. Compare promotion windows with genuinely comparable ordinary windows.
5. Respect promotion start/end times, including two-hour flash sales.
6. Handle Black Friday and other unusual trading periods according to evidence-based comparison rules.
7. Account for the platform cutover and dark days on 12 and 13 July 2025.
8. Use Finance-corrected figures consistently.
9. Produce a queryable curated Iceberg output.
10. Explain every metric and its business meaning.
11. Do not treat revenue as profit unless actual costs and margins support that calculation.
12. Do not invent matching periods, promotion classifications or calculations.
13. Use built-in Spark functions rather than Python or pandas UDFs on high-volume paths.
14. Validate the resulting output and record run metadata.

Keep two workloads conceptually separate:
- A faithful Spark implementation of Adwoa's original Pandas workload for fair benchmarking.
- The corrected production promotion-performance output based on the actual data findings.

Do not mix these two workloads or claim they perform identical calculations if they do not.

Inspect the actual source files and existing implementation before coding.

Provide the complete file and explain the calculations and design decisions.

Generate the complete implementation for:

`work/jobs/05_reprocess_month.py`

Purpose:
Safely reprocess one selected month of Kloud Kart historical data without rebuilding the entire history.

Requirements:

1. Accept a clearly validated year and month.
2. Read only the source data required for that month, including any necessary correction records.
3. Reuse the same transformation, validation, reconciliation and Finance correction logic as the full rebuild.
4. Do not duplicate transformation rules.
5. Update only the affected monthly data in the relevant Iceberg tables.
6. Preserve unaffected months.
7. Make the operation safe to rerun.
8. Handle failed writes and recovery without leaving a misleading partial result.
9. Validate the resulting month after writing by reading it back.
10. Record before-and-after counts and relevant financial totals.
11. Provide a way to compare the reprocessed month against the same month from a full rebuild.
12. Record runtime and run metadata.

Target:
Complete monthly reprocessing in under three minutes, subject to actual measurement.

Do not claim the target has been achieved without execution evidence.

Inspect the existing shared modules and Iceberg table design before coding.

Provide the complete file and explain how it protects unaffected months.

Generate the complete implementation for:

`work/jobs/06_maintain_iceberg_tables.py`

Purpose:
Maintain the curated Kloud Kart Iceberg tables safely and efficiently.

Requirements:

1. Inspect the actual Iceberg version, catalog configuration and table properties.
2. Identify the maintenance operations supported by the supplied environment.
3. Implement appropriate data-file compaction.
4. Implement snapshot expiry with a documented retention policy.
5. Implement orphan-file cleanup safely.
6. Explain the risks and consequences of each maintenance operation.
7. Preserve the ability to demonstrate Finance correction history and relevant before-and-after table versions.
8. Do not rewrite table history unnecessarily for schema or partition evolution.
9. Provide safeguards against deleting files still required by valid snapshots or active operations.
10. Record files processed, files produced, storage changes and execution time where available.
11. Include validation after maintenance.
12. Do not invent retention requirements or claim maintenance performance without actual execution.

Inspect the supplied Iceberg configuration and table design before coding.

Provide the complete file, explain the maintenance decisions and identify which operations require actual environment testing.