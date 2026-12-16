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



# DE05 Performance Optimisation Handover: Job 04 and Job 05

## 1. Your role and engineering approach

Act as a data engineer improving the Kloud Kart DE05 05A pipeline.

Use the supplied lab brief, course resources, Docker configuration, source readers, schemas, generator, Job 04 and Job 05 code as the authority.

Do not redesign the pipeline simply to make it faster. Preserve the existing business rules, data quality checks, reconciliation, Finance audit trail and Iceberg outputs.

Your priorities, in order:

1. Correctness and completeness.
2. Meeting the two runtime requirements.
3. Reproducible performance evidence.
4. Maintainable, understandable code.

Do not invent source columns, data volumes, performance results or requirements. Do not change the prescribed Docker resource limits.

## 2. Job 04: Full-history rebuild

**Current measured result:** 19 minutes 6.4 seconds.

**Requirement:** Complete a full rebuild in under 20 minutes.

**Status:** The current implementation already meets the requirement. Do not treat 15 minutes as a target. The accepted target is under 20 minutes.

### What to investigate

Inspect the actual Job 04 execution plan and Spark UI/History Server evidence before changing code.

Investigate:

- Which stages consume the most time.
- Which transformations cause large shuffles.
- Whether joins have excessive data movement.
- Whether any stage has skewed partitions.
- Whether disk or memory spill is occurring.
- Whether repeated actions cause expensive transformations to execute again.
- Whether persistence is used appropriately and cached data is actually reused.
- Whether partition counts and file sizes are appropriate for the available resources.
- Whether the Iceberg writes and read-back validations account for significant runtime.

Pay particular attention to the event and order processing stages because they handle the largest datasets.

### Optimisation rules

- Preserve explicit source schemas.
- Do not introduce schema inference or schema merging.
- Do not use Python or Pandas UDFs on clickstream events or order lines.
- Preserve platform resend verification.
- Preserve legitimate order-line export versions.
- Preserve current-order derivation.
- Preserve Finance original/corrected records and audit outcomes.
- Preserve row-level reconciliation and exception handling.
- Preserve all nine Iceberg outputs and their existing contracts.
- Do not remove validation merely to improve the benchmark.
- Do not change the 4 CPU / 6 GB / no-swap Spark resource limit.

Test one meaningful change at a time. Compare the result with the accepted 19:06.4 baseline.

**Important:** A faster result is not an improvement if it changes row counts, business logic, reconciliation outcomes or promotion metrics.

### Evidence required

For the baseline and each successful optimisation, record:

- Full rebuild runtime.
- Cold and warm timings where appropriate.
- Relevant Spark stages and task durations.
- Shuffle read/write.
- Memory and disk spill.
- Skew evidence.
- Output row counts.
- Iceberg read-back validation.
- File counts and file sizes where layout changes are tested.

Keep the existing implementation if optimisation risks correctness or does not provide a meaningful improvement.

## 3. Job 05: Monthly reprocessing

**Current measured result:** 238 seconds (3 minutes 58 seconds).

**Requirement:** Under 180 seconds for one business-month reprocessing.

**Current status:** The March 2025 applied run misses the requirement by 58 seconds.

The earlier 168-second run was a dry run, not an Iceberg write. Do not use it as proof that the monthly processing requirement has been met.

The 238-second run successfully wrote and read back:

- `fact_clickstream_event`
- `fact_order_line_original`
- `fact_order_line_corrected`
- `finance_correction_audit`
- `source_reconciliation_counts`
- `source_exceptions`
- Global `fact_promotion_performance`

The measured March results included 3,747,659 clickstream events and 178,030 order lines.

Do not run another `--apply` while investigating or changing the implementation.

### Current timing breakdown

| Stage | Time |
|---|---:|
| Read selected source files | 9.2 s |
| Rebuild clickstream | 44.1 s |
| Rebuild orders and Finance | 23.2 s |
| Incremental promotion calculation | 6.3 s |
| Prepare six monthly output tables | Approximately 46 s |
| Write clickstream table | 27.2 s |
| Write original and corrected orders | 5.6 s |
| Write other monthly tables | Approximately 1.5 s |
| Write global promotion performance | 27.0 s |
| Total | 238 s |

These timings are from the actual March run. Confirm them against the execution log before making further claims.

### Main optimisation opportunities

#### A. Investigate repeated Spark execution

Inspect Job 04's `build_events` and `build_order_history` persistence behaviour, then inspect how Job 05 reuses their returned DataFrames.

Do not assume that every repeated count means recomputation. Job 05 persists its six aligned output DataFrames before counting them.

Determine exactly which upstream DataFrames are cached, which are recomputed and which actions trigger new Spark jobs.

Improve persistence only where it avoids demonstrable repeated work without exhausting the 6 GB memory limit.

#### B. Remove unnecessary source scans

The current `read_selected_sources` function falls back to reading all files for an order source when no files are selected for that source in the target month.

Investigate replacing this fallback with an empty DataFrame using the correct explicit source schema.

Only do this after confirming that the manifest accurately identifies all files containing business timestamps for the target month.

The objective is to avoid scanning unrelated historical exports.

Preserve the normal source-reader contract validation.

#### C. Improve the source manifest

The current manifest records:

- Source name.
- File path.
- Row count.
- Minimum business timestamp.
- Maximum business timestamp.

It currently checks the dataset directory but does not verify that the underlying raw file inventory remains unchanged.

Improve it by recording and validating file inventory metadata, such as file path, size and modification time.

If files have been added, removed or changed, fail clearly and require the manifest to be rebuilt.

Do not silently process an incomplete or stale file selection.

#### D. Investigate clickstream processing

The clickstream stage takes approximately 44 seconds.

Inspect:

- The physical execution plan.
- Product/category join strategy.
- Shuffle operations.
- Partition distribution.
- Resend verification.
- Whether empty platform sources create unnecessary work.
- Whether existing Job 04 transformations are being evaluated more than once.

Do not bypass resend checks when platform resend files are present.

Do not drop clickstream records to reduce runtime.

#### E. Investigate the global promotion-performance write

The incremental calculation takes approximately 6 seconds, but writing the global promotion table takes approximately 27 seconds.

Investigate why writing 74 promotion rows incurs this cost.

Compare safe alternatives, such as the existing full overwrite and a carefully validated targeted Iceberg update.

Any alternative must preserve the exact Job 04 metric definitions:

- Promotion views.
- Cart additions.
- Purchases.
- Orders.
- Net revenue.
- Comparable ordinary-day baseline.
- Comparable-window count.
- Differences and lift percentages.

The baseline uses the same weekday, local start-time offset, duration and category, excluding active-promotion days.

A monthly reprocess must correctly update both actual promotion metrics and baseline contributions. Do not update only promotions whose actual campaign dates fall inside the target month.

#### F. Review validation costs

The current implementation counts prepared output DataFrames and then reads tables back to count the written partitions.

These checks provide useful correctness evidence.

Investigate whether any validation work is duplicated, but do not remove read-back verification simply to meet the time target.

Any replacement validation must be equally reliable and supported by evidence.

#### G. Make dry runs genuinely read-only

The current Job 05 calls `job04.evolve_finance_audit_schema(spark)` before checking whether `--apply` was supplied.

Move schema evolution behind the apply decision, or remove it if the required schema is already present.

A dry run must not modify Iceberg schemas or data.

### Correctness conditions for Job 05

A monthly reprocess must:

- Use business timestamps, not ingestion-folder dates, to identify the business month.
- Include all relevant export versions for that month, including later re-exports.
- Preserve the explicit source contracts.
- Rebuild the month using Job 04 business transformations.
- Preserve original and corrected order-line outputs.
- Preserve Finance correction reasons and audit outcomes.
- Preserve duplicate and unmatched Finance instruction handling.
- Preserve source reconciliation and exception outcomes.
- Update promotion performance using old-versus-new monthly contributions.
- Replace only the intended monthly partitions in the six monthly tables.
- Leave unrelated business-month partitions unchanged.
- Preserve the global reference tables.
- Verify all written partitions and the global promotion result.

Remember that each Iceberg table commit is independent. Do not claim that the seven writes form one atomic transaction. Provide a recovery approach for partial completion.

## 4. Testing strategy

Do not start by applying another full monthly rebuild.

Use this sequence:

1. Preserve the current applied March result as the comparison baseline.
2. Inspect the exact Job 04 and Job 05 code and execution evidence.
3. Make one justified optimisation.
4. Run a dry run.
5. Compare output schemas and row counts with the existing result.
6. Check Finance outcomes, reconciliation and exceptions.
7. Check promotion metrics against the established Job 04 definitions.
8. Check that unrelated partitions are not affected.
9. Only then run an applied test.
10. Measure the complete elapsed time, including writes and read-back validation.

Test more than one month before declaring the implementation general.

Include months with different source-system coverage and months affected by later order exports or platform data.

Do not assume March 2025 is representative of every month.

## 5. Resource constraints

Keep the supplied comparison limits unchanged:

- Spark: 4 CPUs, 6 GB RAM, no swap.
- Pandas: 2 CPUs, 2 GB RAM, no swap.

Do not increase resources to make the benchmark pass.

Do not run multiple Spark jobs concurrently.

## 6. Deliverables from your optimisation work

Return:

1. A complete replacement Job 04 file only if a justified change is necessary.
2. A complete replacement Job 05 file.
3. A concise explanation of every meaningful change and why it is safe.
4. A list of checks proving business logic was preserved.
5. A before-and-after timing table based on actual executions.
6. Spark UI evidence supporting performance claims.
7. Any known limitations or months requiring additional tests.

Do not claim either target has improved until an actual Docker execution confirms it.

## 7. Final decision

Job 04 already meets its requirement at 19:06.4. Protect that result and only make low-risk, evidence-led improvements.

Job 05 is the immediate performance problem. Focus on reducing its 238-second applied runtime to below 180 seconds without weakening correctness.

The goal is not to make the code look optimised. The goal is a reliable, repeatable monthly reprocessing workflow that meets the lab's runtime requirement.