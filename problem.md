DE05 05A: Finalising the curated design and building Job 04
Your reasoning is the right principle for this brief: preserve the source evidence, make every transformation traceable, and provide a reliable current-state view without destroying history.

The full brief strengthens several decisions. In particular, it explicitly requires:
- a curated history of every shopper event and order line;
- Finance corrections merged safely, including awkward rows;
- before-and-after figures using Iceberg time travel;
- schema and partition changes applied to existing tables without rewriting history;
- safe single-month reprocessing;
- a pipeline that Module 5B can read.
That means we should not design only for today's promotion report. We need a durable history that supports the next changes without rebuilding two years of data.

I will treat your submitted positions as the decisions to implement, with the qualifications below. We will build against development data first, test it, and only then run the verified implementation against the full cohort.
1. Final design decisions
Area	Decision	Reason
Order-line history	Preserve legitimate export versions	The brief asks for historical order lines; the source investigation confirms status-only re-exports.
Current order state	Derive a current-version view	Supports straightforward reporting without deleting older versions.
Finance corrections	Separate original and corrected tables	Keeps the uncorrected baseline independently queryable and makes the correction result explicit.
Clickstream resends	Exclude resend copies from the distinct event table, preserve their reconciliation evidence	Prevents double-counting while accounting for every raw row.
Products	Separate Iceberg reference table	Provides a stable product reference for category reporting.
Promotions	Separate Iceberg reference table	Preserves the promotion calendar and supports promotion-window analysis.
Reconciliation	Explicit outcomes plus anti-join checks	Gives both row-level explanations and independent completeness checks.
Storage	Iceberg for curated outputs	Required by the brief and supports snapshots, schema evolution and partition evolution.
Processing	Built-in Spark transformations	Required by the brief; keeps the optimiser able to inspect the plan.
One important refinement: separate original and corrected tables
I agree with your choice, with a precise meaning:
- fact_order_line_original is the curated order-line history before Finance corrections.
- fact_order_line_corrected is the corrected equivalent, retaining the same historical grain and adding the correction result.
- finance_correction_audit records the original correction input, matching result, reason and application outcome.
Both order-line tables will be Iceberg tables. We will record their snapshot IDs for the before-and-after comparison.

This is more explicit than relying on a snapshot alone. The auditor can query the original and corrected datasets directly, while Iceberg still gives us historical table versions and rollback capability.

It also means a correction must be applied to the correct version of an order line, not blindly to every export version sharing its business key.
One rule we must get right before implementation
Finance's correction file identifies an order line using (order_id, line_no). It does not identify a particular export version.

Therefore, our corrected table must not accidentally apply the correction multiple times just because an order line appears in several exports.

My proposed rule is:
- Preserve all versions in fact_order_line_original.
- Resolve the current version of each logical order line.
- Apply the Finance correction once to that current business record in fact_order_line_corrected.
- Keep the correction reason, source row and matching outcome in finance_correction_audit.
- Make it possible to compare original and corrected figures using the same reporting calculation.
That protects historical export evidence and avoids multiplying the correction's financial effect. We will verify the exact correction semantics against the generator and report script before locking the transformation.
2. Physical table contracts we will build towards
Table	Grain	Purpose
fact_order_line_original	One row per order-line export version	Complete original order-line history.
fact_order_line_corrected	One row per current logical order line	Corrected business view for Finance and reporting.
fact_clickstream_event	One row per distinct business event	Unified legacy and platform events, excluding resend copies.
dim_product	One row per product	Product and category reference.
dim_promotion	One row per promotion	Promotion calendar and comparison windows.
finance_correction_audit	One row per Finance correction input	Correction reason, match and application evidence.
source_reconciliation	One row per source record or accounted-for source outcome	Explains accepted records, duplicates, rejected records and quarantined records.
These are proposed table contracts. We will confirm the precise columns and keys against the actual schemas and promotion report before implementation.
3. Two requirements that shape the code
Monthly reprocessing: We must replace or rebuild only the selected month's affected curated data, not append another copy. For the order history, the export date and the order timestamp are different concepts. For clickstream, arrival/partition date and event timestamp are also different. We must use the correct month key for each operation.

Mid-lab changes: The later 90-day-by-day-and-category requirement means our tables need suitable date and category information. The brief also requires adding the correction reason without rebuilding two years of history. We will use Iceberg schema evolution and partition evolution to demonstrate this, rather than designing a rebuild into the change.
4. Before I write Job 04, I need the current code bundle
I have the architecture and the source findings from our previous work, including the existing work/common module responsibilities. However, the actual current project files are not attached to this conversation, and I cannot safely produce a full replacement 04_build_curated_tables.py without checking the exact function signatures, schemas, configuration and test interfaces.

Please upload one ZIP of your current work/ folder, including:
- work/common/
- work/jobs/
- work/tests/
- work/docs/
- work/runbooks/
Do not include .env, secrets or the raw generated history. I already have the lab brief and the generator source from the earlier material.

Once that ZIP is available, I will:
1. Review the existing modules and tests, preserving what is already correct.
2. Write the complete replacement 04_build_curated_tables.py.
3. Add or revise tests for the chosen table contracts, version handling, corrections, resends, reconciliation and reruns.
4. Give you the exact PowerShell commands to run the development-data tests in Docker.
5. Review the actual outputs and fix failures before we move to the full cohort.
We will not treat code that merely runs as a successful pipeline. It must pass the reconciliation and business-rule checks, and its Iceberg tables must be readable and safe to rerun.


