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

Click the first application, the top row:
This is the correct run
KloudKart-05A-Job04-CuratedTables
- App ID: local-1797419358691
- Started: 11:09:17
- Completed: 11:29:08
- Duration: 20 minutes
Click its App ID link:

http://localhost:18080/history/local-1797419358691/jobs/

Once it opens:
1. Click SQL / DataFrame in the top navigation.
2. You should see the list of SQL queries.
3. Share a screenshot of that page, especially the query descriptions and durations.
We'll focus on the longest queries, particularly clickstream processing and the Iceberg write. Don't open the older 09:25 application; that was the first full rebuild.

4.1.2
Jobs
Stages
Storage
Environment
Executors
SQL / DataFrame
KloudKart-05A-Job04-CuratedTables application UI
Spark Jobs (?)
User: jovyan
Started At: 2026/12/16 11:09:17
Total Uptime: 20 min
Scheduling Mode: FIFO
Completed Jobs: 146
 Event Timeline
 Enable zooming
 Completed Jobs (146)
2 Pages. Jump to
1
. Show
100
items in a page.
Page:
1
2
>
Job Id ▾
Description
Submitted
Duration
Stages: Succeeded/Total	Tasks (for all stages): Succeeded/Total
145	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:29:07	9 ms	1/1 (1 skipped)	
1/1 (1 skipped)
144	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:29:07	11 ms	1/1	
1/1
143	
overwrite at NativeMethodAccessorImpl.java:0
overwrite at NativeMethodAccessorImpl.java:0	2026/12/16 11:29:06	1 s	1/1 (1 skipped)	
200/200 (1 skipped)
142	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:29:06	7 ms	1/1 (1 skipped)	
1/1 (1 skipped)
141	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:29:06	5 ms	1/1	
1/1
140	
overwrite at NativeMethodAccessorImpl.java:0
overwrite at NativeMethodAccessorImpl.java:0	2026/12/16 11:29:05	0.7 s	1/1 (1 skipped)	
1/1 (312 skipped)
139	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:29:04	0.7 s	1/1	
312/312
138	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:29:04	8 ms	1/1 (1 skipped)	
1/1 (1 skipped)
137	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:29:04	6 ms	1/1	
1/1
136	
overwrite at NativeMethodAccessorImpl.java:0
overwrite at NativeMethodAccessorImpl.java:0	2026/12/16 11:29:04	0.3 s	1/1 (6 skipped)	
1/1 (1114 skipped)
135	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:29:02	2 s	1/1 (5 skipped)	
600/600 (514 skipped)
134	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:29:02	6 ms	1/1 (1 skipped)	
1/1 (1 skipped)
133	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:29:02	7 ms	1/1	
1/1
132	
overwrite at NativeMethodAccessorImpl.java:0
overwrite at NativeMethodAccessorImpl.java:0	2026/12/16 11:29:02	41 ms	1/1	
1/1
131	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:29:02	8 ms	1/1 (1 skipped)	
1/1 (1 skipped)
130	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:29:02	6 ms	1/1	
1/1
129	
overwrite at NativeMethodAccessorImpl.java:0
overwrite at NativeMethodAccessorImpl.java:0	2026/12/16 11:29:01	65 ms	1/1	
1/1
128	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:29:01	6 ms	1/1 (1 skipped)	
1/1 (1 skipped)
127	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:29:01	7 ms	1/1	
1/1
126	
overwrite at NativeMethodAccessorImpl.java:0
overwrite at NativeMethodAccessorImpl.java:0	2026/12/16 11:29:01	48 ms	1/1 (3 skipped)	
1/1 (202 skipped)
125	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:29:01	0.5 s	1/1 (2 skipped)	
200/200 (2 skipped)
124	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:29:01	6 ms	1/1 (1 skipped)	
1/1 (1 skipped)
123	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:29:01	8 ms	1/1	
1/1
122	
overwrite at NativeMethodAccessorImpl.java:0
overwrite at NativeMethodAccessorImpl.java:0	2026/12/16 11:28:51	9 s	1/1 (3 skipped)	
5/5 (218 skipped)
121	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:28:47	4 s	1/1 (2 skipped)	
200/200 (18 skipped)
120	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:28:47	6 ms	1/1 (1 skipped)	
1/1 (1 skipped)
119	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:28:47	7 ms	1/1	
1/1
118	
overwrite at NativeMethodAccessorImpl.java:0
overwrite at NativeMethodAccessorImpl.java:0	2026/12/16 11:28:36	11 s	1/1 (1 skipped)	
5/5 (9 skipped)
117	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:28:30	6 s	1/1	
9/9
116	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:28:30	7 ms	1/1 (1 skipped)	
1/1 (1 skipped)
115	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:28:30	17 ms	1/1	
1/1
114	
overwrite at NativeMethodAccessorImpl.java:0
overwrite at NativeMethodAccessorImpl.java:0	2026/12/16 11:25:46	2.7 min	1/1 (1 skipped)	
27/27 (303 skipped)
113	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:23:47	2.0 min	1/1	
303/303
112	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:23:46	6 ms	1/1 (1 skipped)	
1/1 (1 skipped)
111	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:23:46	14 ms	1/1	
1/1
110	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:23:45	34 ms	1/1 (1 skipped)	
1/1 (1 skipped)
109	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:23:45	67 ms	1/1	
1/1
108	
first at /home/jovyan/work/jobs/04_build_curated_tables.py:1986
first at /home/jovyan/work/jobs/04_build_curated_tables.py:1986	2026/12/16 11:23:45	52 ms	1/1 (6 skipped)	
1/1 (1114 skipped)
107	
first at /home/jovyan/work/jobs/04_build_curated_tables.py:1986
first at /home/jovyan/work/jobs/04_build_curated_tables.py:1986	2026/12/16 11:23:44	2 s	1/1 (5 skipped)	
600/600 (514 skipped)
106	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:23:43	12 ms	1/1 (2 skipped)	
1/1 (201 skipped)
105	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:23:43	0.3 s	1/1 (1 skipped)	
200/200 (1 skipped)
104	
count at NativeMethodAccessorImpl.java:0
count at NativeMethodAccessorImpl.java:0	2026/12/16 11:23:43	0.3 s	1/1 (1 skipped)	
200/200 (1 skipped)
103	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:23:43	39 ms	1/1 (4 skipped)	
1/1 (508 skipped)
102	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:23:42	0.6 s	1/1 (3 skipped)	
4/4 (504 skipped)
101	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:23:42	85 ms	1/1 (4 skipped)	
1/1 (222 skipped)
100	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:23:36	6 s	1/1 (3 skipped)	
4/4 (218 skipped)
99	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:23:29	11 s	1/1 (1 skipped)	
200/200 (303 skipped)
98	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:23:29	7 s	1/1 (2 skipped)	
200/200 (18 skipped)
97	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:23:29	0.1 s	1/1	
1/1
96	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:23:29	0.1 s	1/1	
1/1
95	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:23:29	46 ms	1/1 (4 skipped)	
1/1 (222 skipped)
94	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:23:29	0.2 s	1/1	
4/4
93	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:23:28	0.3 s	1/1 (2 skipped)	
1/1 (503 skipped)
92	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:23:26	2 s	1/1 (3 skipped)	
4/4 (218 skipped)
91	
$anonfun$withThreadLocalCaptured$2 at Completabl
You're on the correct application and the Jobs page. Thanks, this gives us useful evidence.

The most important entries are:
Job	Duration	What it tells us
113	2.0 min	Clickstream shuffle preparation
114	2.7 min	Clickstream Iceberg overwrite
82	32 sec	Reconciliation-related processing
63	25 sec	Orders/Finance processing
Jobs 113 and 114 are particularly important, but we must inspect their stages before deciding how to optimise them.
Next: open Job 113
Click the 113 link in the Job Id column.

On the Job Details page, share:
- The stage table.
- The event timeline, if visible.
- Any summary metrics showing input, shuffle read/write, and task duration.
Then do the same for Job 114.

Why these two? They are the largest identifiable jobs in the clickstream write path. We need to determine whether the expensive part is shuffle preparation, partition distribution, or writing the output. That will tell us where a meaningful five-minute saving might come from, without weakening the data checks or changing the monthly Iceberg partitioning.

4.1.2
Jobs
Stages
Storage
Environment
Executors
SQL / DataFrame
KloudKart-05A-Job04-CuratedTables application UI
Spark Jobs (?)
User: jovyan
Started At: 2026/12/16 11:09:17
Total Uptime: 20 min
Scheduling Mode: FIFO
Completed Jobs: 146
 Event Timeline
 Enable zooming
 Completed Jobs (146)
2 Pages. Jump to
2
. Show
100
items in a page.
Page:
<
1
2
Job Id ▾
Description
Submitted
Duration
Stages: Succeeded/Total	Tasks (for all stages): Succeeded/Total
45	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:21:26	0.2 s	1/1 (1 skipped)	
1/1 (1 skipped)
44	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:21:18	8 s	1/1	
1/1
43	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:21:18	9 s	1/1	
9/9
42	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:21:18	4 s	1/1	
9/9
41	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:21:17	10 ms	1/1 (1 skipped)	
1/1 (9 skipped)
40	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:21:16	1.0 s	1/1	
9/9
39	
head at /home/jovyan/work/jobs/04_build_curated_tables.py:1052
head at /home/jovyan/work/jobs/04_build_curated_tables.py:1052	2026/12/16 11:21:16	24 ms	1/1 (2 skipped)	
1/1 (2 skipped)
38	
head at /home/jovyan/work/jobs/04_build_curated_tables.py:1052
head at /home/jovyan/work/jobs/04_build_curated_tables.py:1052	2026/12/16 11:21:16	70 ms	1/1 (1 skipped)	
1/1 (1 skipped)
37	
head at /home/jovyan/work/jobs/04_build_curated_tables.py:1052
head at /home/jovyan/work/jobs/04_build_curated_tables.py:1052	2026/12/16 11:21:16	0.1 s	1/1	
1/1
36	
head at /home/jovyan/work/jobs/04_build_curated_tables.py:1038
head at /home/jovyan/work/jobs/04_build_curated_tables.py:1038	2026/12/16 11:21:15	76 ms	1/1	
1/1
35	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:21:15	13 ms	1/1 (5 skipped)	
1/1 (30 skipped)
34	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:21:14	2 s	1/1 (4 skipped)	
4/4 (26 skipped)
33	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:21:09	4 s	1/1 (1 skipped)	
4/4 (9 skipped)
32	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:21:07	4 s	1/1 (1 skipped)	
4/4 (9 skipped)
31	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:21:05	5 s	1/1	
9/9
30	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:21:05	3 s	1/1	
9/9
29	
head at /home/jovyan/work/jobs/04_build_curated_tables.py:249
head at /home/jovyan/work/jobs/04_build_curated_tables.py:249	2026/12/16 11:21:00	5 s	1/1 (1 skipped)	
3/3 (9 skipped)
28	
head at /home/jovyan/work/jobs/04_build_curated_tables.py:249
head at /home/jovyan/work/jobs/04_build_curated_tables.py:249	2026/12/16 11:20:56	3 s	1/1 (1 skipped)	
1/1 (9 skipped)
27	
head at /home/jovyan/work/jobs/04_build_curated_tables.py:249
head at /home/jovyan/work/jobs/04_build_curated_tables.py:249	2026/12/16 11:20:53	3 s	1/1	
9/9
26	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:20:53	12 ms	1/1 (1 skipped)	
1/1 (9 skipped)
25	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:20:52	0.3 s	1/1	
9/9
24	
count at NativeMethodAccessorImpl.java:0
count at NativeMethodAccessorImpl.java:0	2026/12/16 11:20:28	24 s	1/1	
9/9
23	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:20:28	18 ms	1/1	
1/1
22	
first at /home/jovyan/work/jobs/04_build_curated_tables.py:664
first at /home/jovyan/work/jobs/04_build_curated_tables.py:664	2026/12/16 11:20:27	36 ms	1/1 (4 skipped)	
1/1 (1009 skipped)
21	
first at /home/jovyan/work/jobs/04_build_curated_tables.py:664
first at /home/jovyan/work/jobs/04_build_curated_tables.py:664	2026/12/16 11:19:58	29 s	1/1 (3 skipped)	
100/100 (909 skipped)
20	
first at /home/jovyan/work/jobs/04_build_curated_tables.py:664
first at /home/jovyan/work/jobs/04_build_curated_tables.py:664	2026/12/16 11:18:32	1.4 min	1/1	
303/303
19	
first at /home/jovyan/work/jobs/04_build_curated_tables.py:664
first at /home/jovyan/work/jobs/04_build_curated_tables.py:664	2026/12/16 11:18:32	1.3 min	1/1	
303/303
18	
first at /home/jovyan/work/jobs/04_build_curated_tables.py:664
first at /home/jovyan/work/jobs/04_build_curated_tables.py:664	2026/12/16 11:18:32	7 s	1/1	
303/303
17	
collect at /home/jovyan/work/jobs/04_build_curated_tables.py:729
collect at /home/jovyan/work/jobs/04_build_curated_tables.py:729	2026/12/16 11:18:31	10 ms	1/1 (2 skipped)	
1/1 (304 skipped)
16	
collect at /home/jovyan/work/jobs/04_build_curated_tables.py:729
collect at /home/jovyan/work/jobs/04_build_curated_tables.py:729	2026/12/16 11:18:31	35 ms	1/1 (1 skipped)	
1/1 (303 skipped)
15	
collect at /home/jovyan/work/jobs/04_build_curated_tables.py:729
collect at /home/jovyan/work/jobs/04_build_curated_tables.py:729	2026/12/16 11:18:31	47 ms	1/1 (1 skipped)	
1/1 (303 skipped)
14	
collect at /home/jovyan/work/jobs/04_build_curated_tables.py:729
collect at /home/jovyan/work/jobs/04_build_curated_tables.py:729	2026/12/16 11:18:11	20 s	1/1	
303/303
13	
collect at /home/jovyan/work/jobs/04_build_curated_tables.py:714
collect at /home/jovyan/work/jobs/04_build_curated_tables.py:714	2026/12/16 11:18:11	41 ms	1/1 (2 skipped)	
1/1 (304 skipped)
12	
collect at /home/jovyan/work/jobs/04_build_curated_tables.py:714
collect at /home/jovyan/work/jobs/04_build_curated_tables.py:714	2026/12/16 11:18:11	48 ms	1/1 (1 skipped)	
1/1 (303 skipped)
11	
collect at /home/jovyan/work/jobs/04_build_curated_tables.py:714
collect at /home/jovyan/work/jobs/04_build_curated_tables.py:714	2026/12/16 11:18:11	84 ms	1/1 (1 skipped)	
1/1 (303 skipped)
10	
collect at /home/jovyan/work/jobs/04_build_curated_tables.py:714
collect at /home/jovyan/work/jobs/04_build_curated_tables.py:714	2026/12/16 11:17:52	19 s	1/1	
303/303
9	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:17:51	70 ms	1/1 (1 skipped)	
1/1 (303 skipped)
8	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:17:42	9 s	1/1	
303/303
7	
count at NativeMethodAccessorImpl.java:0
count at NativeMethodAccessorImpl.java:0	2026/12/16 11:10:14	7.5 min	1/1	
303/303
6	
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768	2026/12/16 11:10:13	0.1 s	1/1	
1/1
5	
head at /home/jovyan/work/jobs/04_build_curated_tables.py:444
head at /home/jovyan/work/jobs/04_build_curated_tables.py:444	2026/12/16 11:10:12	68 ms	1/1	
1/1
4	
head at /home/jovyan/work/jobs/04_build_curated_tables.py:249
head at /home/jovyan/work/jobs/04_build_curated_tables.py:249	2026/12/16 11:10:11	36 ms	1/1 (1 skipped)	
1/1 (1 skipped)
3	
head at /home/jovyan/work/jobs/04_build_curated_tables.py:249
head at /home/jovyan/work/jobs/04_build_curated_tables.py:249	2026/12/16 11:10:11	0.1 s	1/1	
1/1
2	
head at /home/jovyan/work/jobs/04_build_curated_tables.py:249
head at /home/jovyan/work/jobs/04_build_curated_tables.py:249	2026/12/16 11:10:11	97 ms	1/1 (1 skipped)	
1/1 (1 skipped)
1	
head at /home/jovyan/work/jobs/04_build_curated_tables.py:249
head at /home/jovyan/work/jobs/04_build_curated_tables.py:249	2026/12/16 11:10:10	0.9 s	1/1	
1/1
0	
Listing leaf files and directories for 9199 paths:
file:/home/jovyan/data/history/clickstream/ingest_date=2025-07-13/mb-00008.parquet, ...
parquet at NativeMethodAccessorImpl.java:0	2026/12/16 11:09:28	38 s	1/1	
9199/9199
2 Pages. Jump to
2
. Show
100
items in a page.
Page:
<
1
2
This is page 2 of the Jobs list, and it reveals something important: I want to change our investigation order.

Look at Job 7:
Highest priority
- Description: count at NativeMethodAccessorImpl.java:0
- Duration: 7.5 minutes
- Submitted: 11:10:14
That is longer than either Job 113 or Job 114. It is likely the initial events_all.count() action that materialises the 107.9 million clickstream records for caching.

We should investigate this first because saving time here could make a substantial difference.
Next step
Click the 7 link in the Job Id column on this page.

On the Job Details page, share the stage table and its metrics, especially:
- Input size and records
- Shuffle read/write
- Task duration (median and maximum)
- Memory and disk spill
After Job 7, we'll investigate Jobs 113 and 114. This gives us a more evidence-led route towards the 15-minute target.

This is for job 7 image 4.1.2 (image)
- Jobs
- Stages
- Storage
- Environment
- Executors
- SQL / DataFrame
KloudKart-05A-Job04-CuratedTables application UI
Details for Job 7
- Status: SUCCEEDED
- Submitted: 2026/12/16 11:10:14
- Duration: 7.5 min
- Associated SQL Query: 3
- Completed Stages: 1
Event Timeline

Enable zooming

svg

svg

DAG Visualization

Stage 9Scan parquet WholeStageCodegen (3)Scan parquet WholeStageCodegen (4)UnionmapPartitionsInternalmapPartitionsInternalFileScanRDD [24]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768MapPartitionsRDD [25]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768MapPartitionsRDD [26]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768FileScanRDD [27]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768MapPartitionsRDD [28]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768MapPartitionsRDD [29]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768UnionRDD [30]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768MapPartitionsRDD [31]count at NativeMethodAccessorImpl.java:0AdaptiveSparkPlan isFinalPlan=false\n+- Union\n   :- Project [product_id#130, event_id#126, session_id#1, customer_id#129L, event_type#128, event_ts#127, price_ghs#132, device#7, city#8, referrer#9, order_id#131, year#11, month#12, source_file#14, legacy AS source_system#125, event_date#133, event_month#134, is_resend#135, outcome#136, business_month#137, category#64, null AS price_pesewas#162L, null AS app_version#163, null AS ingest_date#164]\n   :  +- BroadcastHashJoin [product_id#130], [product_id#62], LeftOuter, BuildRight, false\n   :     :- Project [event_id#126, session_id#1, customer_id#129L, product_id#130, event_type#128, event_ts#127, price_ghs#132, device#7, city#8, referrer#9, order_id#131, year#11, month#12, source_file#14, event_date#133, event_month#134, is_resend#135, CASE WHEN is_resend#135 THEN duplicate_resend WHEN isnull(event_ts#127) THEN rejected_missing_timestamp WHEN ((event_date#133 < 2024-10-01) OR (event_date#133 > 2026-09-30)) THEN outside_history_window ELSE accepted END AS outco... [32] [Cached]count at NativeMethodAccessorImpl.java:0
 Completed Stages (1)
1 Pages. Jump to. Showitems in a page.

Page:
-
1 Pages. Jump to. Showitems in a page.

Page:
-
 4.1.2
Jobs
Stages
Storage
Environment
Executors
SQL / DataFrame
KloudKart-05A-Job04-CuratedTables application UI
Details for Stage 9 (Attempt 0)
Submitted: 2026/12/16 11:10:14
Duration 7.5 min
Resource Profile Id: 0
Total Time Across All Tasks: 30 min
Locality Level Summary: Process local: 303
Input Size / Records: 22.6 MiB / 107923388
Associated Job Ids: 7 
 DAG Visualization
Stage 9
Scan parquet 
WholeStageCodegen (3)
Scan parquet 
WholeStageCodegen (4)
Union
mapPartitionsInternal
mapPartitionsInternal
FileScanRDD [24]
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
MapPartitionsRDD [25]
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
MapPartitionsRDD [26]
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
FileScanRDD [27]
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
MapPartitionsRDD [28]
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
MapPartitionsRDD [29]
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
UnionRDD [30
This is very useful. We have found a major performance bottleneck, and it is more specific than simply saying the clickstream is large.
What Job 7 tells us
Job 7 is the events_all.count() action. It materialises the cached clickstream DataFrame, processing 107,923,388 rows across 303 tasks.

The important evidence is:
- Total job duration: 7.5 minutes.
- Median task duration: 0.7 seconds.
- Maximum task duration: 1.4 minutes.
- Median task input: approximately 43,059 rows.
- Maximum task input: 5,315,467 rows.
- GC time is low for most tasks, but reaches 4 seconds on the slowest tasks.
- No shuffle is shown for this stage.
The task distribution is highly uneven. Some tasks process around 43,000 rows while others process more than 5 million. The largest task handles about 123 times the median row count.

That points to uneven input partition sizes and long-running tasks, not a shuffle bottleneck in this particular job.

There is also an important distinction: the 7.5 minutes is not just the cost of counting. Spark is reading, normalising, joining product categories, deriving outcomes, and materialising the persisted DataFrame.
The next check
Before changing the code, I want to see the physical execution plan and its scan metrics. That will help us decide whether to address the source-file layout, the scan partitioning, or the transformations.

On the Job 7 page, click Associated SQL Query: 3:

http://localhost:18080/history/local-1797419358691/SQL/execution/?id=3

Please share the Details section, particularly:
- The physical plan.
- Scan parquet metrics.
- Any details for the cached relation.
- The duration and associated stages.
Why this matters: I don't want to increase partition sizes or change caching blindly. The task imbalance is clear, but we need to identify its cause before choosing a safe optimisation. We need to preserve all 107.9 million raw clickstream outcomes and the existing reconciliation guarantees.

image 4.1.2 (image)
- Jobs
- Stages
- Storage
- Environment
- Executors
- SQL / DataFrame
KloudKart-05A-Job04-CuratedTables application UI
Details for Query 3
- Submitted Time: 2026/12/16 11:10:13
- Duration: 7.6 min
- Succeeded Jobs: 6 7 8 9
 
               SVG               DOT               TXT              Download
 Plan Visualization
Show the Stage ID and Task ID that corresponds to the max metric

WholeStageCodegen (2) duration: 22 msWholeStageCodegen (1) duration: total (min, med, max )31.1 s (5 ms, 10 ms, 1.7 s )WholeStageCodegen (3) duration: total (min, med, max )18.1 m (0 ms, 0 ms, 2.7 m )WholeStageCodegen (1) duration: 102 msWholeStageCodegen (4) duration: total (min, med, max )41.5 m (0 ms, 1.4 s, 2.6 m )AdaptiveSparkPlanHashAggregatetime in aggregation build: 22 msnumber of output rows: 1Exchangeshuffle records written: 303records read: 303local bytes read: 17.5 KiBlocal blocks read: 303data size total (min, med, max )4.7 KiB (16.0 B, 16.0 B, 16.0 B )shuffle write time total (min, med, max )185 ms (0 ms, 0 ms, 20 ms )fetch wait time: 0 msnumber of partitions: 1shuffle bytes written total (min, med, max )17.5 KiB (59.0 B, 59.0 B, 59.0 B )HashAggregatetime in aggregation build total (min, med, max )30.8 s (5 ms, 9 ms, 1.7 s )number of output rows: 303InMemoryTableScannumber of output rows: 107,923,388AdaptiveSparkPlanUnionProjectBroadcastHashJoinnumber of output rows: 35,338,244ProjectProjectProjectProjectColumnarToRownumber of output rows: 35,338,244number of input batches: 8,641Scan parquet number of files read: 30scan time total (min, med, max )8.6 s (0 ms, 0 ms, 1.5 s )dynamic partition pruning time: 0 msmetadata time: 1 mssize of files read: 692.6 MiBnumber of output rows: 35,338,244number of partitions read: 11BroadcastExchangetime to broadcast: 9 mstime to build: 27 mstime to collect: 226 msnumber of output rows: 1,200data size: 1033.4 KiBFilternumber of output rows: 1,200ColumnarToRownumber of output rows: 1,200number of input batches: 1Scan parquet number of files read: 1scan time: 98 msmetadata time: 1 mssize of files read: 31.2 KiBnumber of output rows: 1,200ProjectBroadcastHashJoinnumber of output rows: 72,585,144ProjectProjectProjectColumnarToRownumber of output rows: 72,585,144number of input batches: 23,669Scan parquet number of files read: 9,199scan time total (min, med, max )41.9 s (0 ms, 77 ms, 2.1 s )dynamic partition pruning time: 0 msmetadata time: 16 mssize of files read: 1270.9 MiBnumber of output rows: 72,585,144number of partitions read: 448
 Plan Details
Worked for 10s
This confirms where the 7.6 minutes is going. It also reveals a potential improvement worth investigating.
What Query 3 tells us
1. The platform clickstream has a small-file problem.
Source	Files	Data read	Partitions
Legacy clickstream	30	692.6 MiB	11
Platform clickstream	9,199	1,270.9 MiB	448
Products	1	31.2 KiB	1
The platform source averages approximately 142 KiB per file. That's a lot of files for only about 1.24 GiB of data.

2. The category join is not the obvious bottleneck.

The product lookup has only 1,200 rows and is broadcast. The broadcast itself takes very little time.

3. The cache materialisation is expensive.

The plan confirms that the count reads the union of both sources, performs the transformations and joins, and materialises 107,923,388 rows in the persisted DataFrame.

The scan metrics show approximately 42 seconds of aggregate platform scan time. Therefore, simply blaming file reading would be misleading. The longer task durations and materialisation work need further investigation.
What I want to inspect next
Before changing Job04, let's inspect the clickstream write. This is the other major cost, and it may offer a safer optimisation opportunity.

Return to the Jobs page:

http://localhost:18080/history/local-1797419358691/jobs/

Open Job 113 and share its Stage Details, particularly:
- Duration and task distribution
- Shuffle write size and records
- Memory spill and disk spill, if displayed
We'll then inspect Job 114.

My current suspicion: the 9,199 small source files and uneven input partitions are contributing to the cost, but I won't prescribe a partition-setting change until we compare that with the write-stage evidence. We need a measured change that can save roughly five minutes without sacrificing the data checks.

This is for 113 image 4.1.2 (image)
- Jobs
- Stages
- Storage
- Environment
- Executors
- SQL / DataFrame
KloudKart-05A-Job04-CuratedTables application UI
Details for Job 113
- Status: SUCCEEDED
- Submitted: 2026/12/16 11:23:47
- Duration: 2.0 min
- Associated SQL Query: 30
- Completed Stages: 1
Event Timeline

Enable zooming

svg

svg

DAG Visualization

Stage 260Scan parquet WholeStageCodegen (3)Scan parquet WholeStageCodegen (4)UnionmapPartitionsInternalmapPartitionsInternalInMemoryTableScanWholeStageCodegen (1)ExchangeFileScanRDD [24]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768MapPartitionsRDD [25]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768MapPartitionsRDD [26]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768FileScanRDD [27]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768MapPartitionsRDD [28]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768MapPartitionsRDD [29]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768UnionRDD [30]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768MapPartitionsRDD [31]count at NativeMethodAccessorImpl.java:0AdaptiveSparkPlan isFinalPlan=false\n+- Union\n   :- Project [product_id#130, event_id#126, session_id#1, customer_id#129L, event_type#128, event_ts#127, price_ghs#132, device#7, city#8, referrer#9, order_id#131, year#11, month#12, source_file#14, legacy AS source_system#125, event_date#133, event_month#134, is_resend#135, outcome#136, business_month#137, category#64, null AS price_pesewas#162L, null AS app_version#163, null AS ingest_date#164]\n   :  +- BroadcastHashJoin [product_id#130], [product_id#62], LeftOuter, BuildRight, false\n   :     :- Project [event_id#126, session_id#1, customer_id#129L, product_id#130, event_type#128, event_ts#127, price_ghs#132, device#7, city#8, referrer#9, order_id#131, year#11, month#12, source_file#14, event_date#133, event_month#134, is_resend#135, CASE WHEN is_resend#135 THEN duplicate_resend WHEN isnull(event_ts#127) THEN rejected_missing_timestamp WHEN ((event_date#133 < 2024-10-01) OR (event_date#133 > 2026-09-30)) THEN outside_history_window ELSE accepted END AS outco... [32] [Cached]count at NativeMethodAccessorImpl.java:0MapPartitionsRDD [497]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768MapPartitionsRDD [498]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768MapPartitionsRDD [499]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768MapPartitionsRDD [500]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768MapPartitionsRDD [501]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
 Completed Stages (1)
1 Pages. Jump to. Showitems in a page.

Page:
-
1 Pages. Jump to. Showitems in a page.

Page:
-
 4.1.2
Jobs
Stages
Storage
Environment
Executors
SQL / DataFrame
KloudKart-05A-Job04-CuratedTables application UI
Details for Stage 260 (Attempt 0)
Submitted: 2026/12/16 11:23:47
Duration 2.0 min
Resource Profile Id: 0
Total Time Across All Tasks: 7.9 min
Locality Level Summary: Process local: 303
Input Size / Records: 4.8 GiB / 10984
Shuffle Write Size / Records: 8.2 GiB / 107493310
Associated Job Ids: 113 
 DAG Visualization
Stage 260
Scan parquet 
WholeStageCodegen (3)
Scan parquet 
WholeStageCodegen (4)
Union
mapPartitionsInternal
mapPartitionsInternal
InMemoryTableScan
WholeStageCodegen (1)
Exchange
FileScanRDD [24]
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
MapPartitionsRDD [25]
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
MapPartitionsRDD [26]
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
FileScanRDD [27]
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
MapPartitionsRDD [28]
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
MapPartitionsRDD [29]
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
UnionRDD [30]
$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
MapPartitionsRDD [31]
count at NativeMethodAccessorImpl.java:0
AdaptiveSparkPlan isFinalPlan=false\n+- Union\n :- Project [product_id#130, event_id#126, session_id#1, customer_id#129L, event_type#128, event_ts#127, price_ghs#132, device#7, city#8, referrer#9, order_id#131, year#11, month#12, source_file#14, legacy AS source_system#125, event_date#133, event_month#134, is_resend#135, outcome#136, business_month#137, category#64, null AS price_pesewas#162L, null AS app_version#163, null AS ingest_date#164]\n : +- BroadcastHashJoin [product_id#130], [product_id#62], LeftOuter, BuildRight, false\n : :- Project [event_id#126,
Worked for 11s
This second full-history run gives us useful evidence. It confirms the same expensive parts of Job 04 are recurring, rather than being a one-off slow run.
1. Job 7 / Query 3: building the cached clickstream
7.5 minutes
- Spark processed 107,923,388 clickstream rows across 303 tasks.
- The query scanned 30 legacy Parquet files (692.6 MiB) and 9,199 platform files (1,270.9 MiB).
- The product lookup was broadcast: 1,200 rows, approximately 1 MiB. That is sensible.
- The task distribution was uneven. The median task processed 43,059 records, while the largest processed 5,315,467. That is roughly 123 times the median.
What this means: the initial read, normalisation, joins and persistence of events_all are expensive. The cache is being populated here; the count is not a cheap metadata operation. The uneven task distribution is worth recording as a performance finding.

One important distinction: the 18.1-minute and 41.5-minute WholeStageCodegen figures in Query 3 are aggregated task time, not additional wall-clock time. The stage itself took 7.5 minutes.
2. Job 113 / Stage 260: preparing the clickstream write
- 303 tasks succeeded.
- Stage duration: 2.0 minutes.
- Shuffle written: 8.2 GiB, containing 107,493,310 records.
- Median task wrote 3.5 MiB / 43,059 records.
- Largest task wrote 383.5 MiB / 5,315,467 records.
- Maximum task duration: 23 seconds.
- GC time was low.
What this means: the write path is creating a substantial shuffle. The same uneven record distribution appears again. However, the stage completed successfully, and the task-duration figures do not suggest a single extreme straggler holding up the entire stage.
3. What I conclude so far
I would not change the DISK_ONLY caching strategy yet. These screenshots show that the initial cache population is expensive, but they do not show that removing the cache would make the overall pipeline faster. It could instead cause the same transformations to run repeatedly.

The more important remaining evidence is the next stage, where Spark reads that shuffle and writes the Iceberg files. We need to distinguish shuffle preparation from the actual Iceberg write before choosing an optimisation.

Please send the Job 114 / Stage 262 details from this run, particularly its task summary and shuffle-read/output figures. Then we can make the performance decision without another round of speculative code changes.

image 4.1.2 (image)
- Jobs
- Stages
- Storage
- Environment
- Executors
- SQL / DataFrame
KloudKart-05A-Job04-CuratedTables application UI
Details for Job 114
- Status: SUCCEEDED
- Submitted: 2026/12/16 11:25:46
- Duration: 2.7 min
- Associated SQL Query: 30
- Completed Stages: 1
- Skipped Stages: 1
Event Timeline

Enable zooming

svg

svg

DAG Visualization

Stage 261 (skipped)Scan parquet WholeStageCodegen (3)Scan parquet WholeStageCodegen (4)UnionmapPartitionsInternalmapPartitionsInternalInMemoryTableScanWholeStageCodegen (1)ExchangeFileScanRDD [24]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768MapPartitionsRDD [25]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768MapPartitionsRDD [26]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768FileScanRDD [27]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768MapPartitionsRDD [28]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768MapPartitionsRDD [29]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768UnionRDD [30]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768MapPartitionsRDD [31]count at NativeMethodAccessorImpl.java:0AdaptiveSparkPlan isFinalPlan=false\n+- Union\n   :- Project [product_id#130, event_id#126, session_id#1, customer_id#129L, event_type#128, event_ts#127, price_ghs#132, device#7, city#8, referrer#9, order_id#131, year#11, month#12, source_file#14, legacy AS source_system#125, event_date#133, event_month#134, is_resend#135, outcome#136, business_month#137, category#64, null AS price_pesewas#162L, null AS app_version#163, null AS ingest_date#164]\n   :  +- BroadcastHashJoin [product_id#130], [product_id#62], LeftOuter, BuildRight, false\n   :     :- Project [event_id#126, session_id#1, customer_id#129L, product_id#130, event_type#128, event_ts#127, price_ghs#132, device#7, city#8, referrer#9, order_id#131, year#11, month#12, source_file#14, event_date#133, event_month#134, is_resend#135, CASE WHEN is_resend#135 THEN duplicate_resend WHEN isnull(event_ts#127) THEN rejected_missing_timestamp WHEN ((event_date#133 < 2024-10-01) OR (event_date#133 > 2026-09-30)) THEN outside_history_window ELSE accepted END AS outco... [32] [Cached]count at NativeMethodAccessorImpl.java:0MapPartitionsRDD [497]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768MapPartitionsRDD [498]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768MapPartitionsRDD [499]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768MapPartitionsRDD [500]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768MapPartitionsRDD [501]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768Stage 262AQEShuffleReadShuffledRowRDD [502] [Unordered]$anonfun$withThreadLocalCaptured$2 at CompletableFuture.java:1768
 Completed Stages (1)
1 Pages. Jump to. Showitems in a page.

Page:
-
1 Pages. Jump to. Showitems in a page.

Page:
-
 Skipped Stages (1)
1 Pages. Jump to. Showitems in a page.

Page:
-
| [Stage Id ▾](http://localhost:18080/history/local-1797419358691/jobs/job/?id=114\&pendingStage.sort=Stage+Id\&pe
Good. These screenshots give us enough evidence to explain the main performance cost in Job 04. They also show that the second run is behaving differently from the first in an important way.
1. Query 3: materialising the clickstream
7.6 minutes
Query 3 is the initial events_all.count() that materialises the persisted clickstream DataFrame.

The important figures are:
Metric	Result
Input rows	107,923,388
Input files	9,229
Input size	~1.92 GiB
Stage tasks	303
Stage duration	7.5 min
Maximum task duration	1.4 min
Median task duration	0.7 sec
The source scans themselves are not the main concern:
- Legacy: 30 files, 692.6 MiB, 35.3 million rows.
- Platform: 9,199 files, 1,270.9 MiB, 72.6 million rows.
- Product lookup: 1,200 rows, broadcast successfully.
The striking detail is the task distribution. Most tasks processed around 43,000 rows, but some processed over 5 million. That is substantial input imbalance.

Interpretation: the initial clickstream materialisation is expensive partly because Spark is processing uneven source partitions. It is not simply spending 7.6 minutes counting rows.
2. Job 113: preparing the Iceberg write
2.0 minutes
Metric	Result
Input	4.8 GiB
Shuffle records written	107,493,310
Shuffle data written	8.2 GiB
Tasks	303
Maximum task duration	23 sec
Median task duration	0.1 sec
This stage creates the shuffle needed before writing the partitioned Iceberg table.

The task distribution is uneven: the largest task writes approximately 383.5 MiB and 5.3 million records, while the median writes 3.5 MiB and 43,059 records.

That is consistent with the uneven input distribution seen in Query 3.

GC is low, so this does not look primarily like a garbage-collection problem.
3. Job 114: writing the Iceberg table
2.7 minutes
Metric	Result
Shuffle read	8.2 GiB
Records read	107,493,310
Output	1,694.1 MiB
Records written	107,493,310
Tasks	27
Median task duration	25 sec
Maximum task duration	34 sec
This is a reasonably balanced write stage. The task durations are between 8 and 34 seconds, and there is no meaningful shuffle fetch wait.

The 8.2 GiB shuffle is read and written into approximately 1.65 GiB of output. The shuffle is therefore a significant cost, but the final write tasks do not show severe skew.
4. What changed compared with the first run?
The first full run took 20m27s. This second application's run ID is different, and the screenshots show Query 3 taking 7.6 minutes and the clickstream write taking about 4.7 minutes combined.

We still need the second application's overall duration and final Job04 log before comparing total runtimes. We should not assume that the second run has met the 20-minute target.

My conclusion so far:
- The broadcast product join is working as intended.
- The clickstream source has uneven partition sizes.
- The shuffle before the Iceberg write is substantial.
- The final Iceberg write tasks are reasonably balanced.
- There is no evidence here that increasing memory or changing the partition scheme is the right fix.
5. What I recommend next
I would not change the caching strategy or Iceberg distribution settings yet. We have evidence of uneven input partitions, but changing the write distribution could create too many small files and undermine the current monthly layout.

Let's close the performance investigation with the overall result of this second run. Please share the final Job04 log lines showing:
- STATUS
- DURATION_SECONDS
- the final table counts, if logged
Then we can record the benchmark honestly and move on to validating the promotion output and monthly reprocessing. We do not need another round of exploratory Spark UI screenshots. 

2026-12-16 11:09:15,393 JOB=04_build_curated_tables RUN_ID=20261216_110915_b63855 PARAMETERS={'dataset': '/home/jovyan/data/history'}
2026-12-16 11:09:21,549 DATASET_DIR=/home/jovyan/data/history
2026-12-16 11:09:21,550 START read sources
2026-12-16 11:10:12,201 END read sources seconds=50.7
2026-12-16 11:10:12,202 START clickstream
2026-12-16 11:17:51,680 All raw clickstream rows (with outcomes) rows=107,923,388
2026-12-16 11:18:11,388 EVENT_OUTCOME legacy accepted 35,338,131
2026-12-16 11:18:11,389 EVENT_OUTCOME legacy outside_history_window 113
2026-12-16 11:18:11,390 EVENT_OUTCOME platform accepted 72,155,179
2026-12-16 11:18:11,391 EVENT_OUTCOME platform duplicate_resend 429,495
2026-12-16 11:18:11,392 EVENT_OUTCOME platform outside_history_window 470
2026-12-16 11:18:31,844 EVENT_TYPE legacy cart_add 3,610,635
2026-12-16 11:18:31,845 EVENT_TYPE legacy page_view 26,462,704
2026-12-16 11:18:31,846 EVENT_TYPE legacy purchase 1,672,489
2026-12-16 11:18:31,847 EVENT_TYPE legacy search 2,210,237
2026-12-16 11:18:31,848 EVENT_TYPE legacy wishlist 1,382,066
2026-12-16 11:18:31,849 EVENT_TYPE platform cart_add 7,371,219
2026-12-16 11:18:31,850 EVENT_TYPE platform page_view 54,031,480
2026-12-16 11:18:31,851 EVENT_TYPE platform purchase 3,416,990
2026-12-16 11:18:31,851 EVENT_TYPE platform search 4,514,241
2026-12-16 11:18:31,852 EVENT_TYPE platform wishlist 2,821,249
2026-12-16 11:20:27,939 RESEND_CHECK {'joined_rows': 429495, 'distinct_resend_ids': 429495, 'without_original': 0, 'payload_differs': 0}
2026-12-16 11:20:27,979 END clickstream seconds=615.8
2026-12-16 11:20:27,980 START orders and Finance
2026-12-16 11:20:53,343 All raw order rows (with outcomes) rows=5,310,290
2026-12-16 11:21:15,649 CROSS_SYSTEM_ORDER_LINE_OVERLAP lines=0
2026-12-16 11:21:47,883 Corrected current order lines rows=5,089,479
2026-12-16 11:21:54,097 Finance audit rows rows=1,891
2026-12-16 11:21:54,098 ORDER_VERSIONS history=5,310,290 current=5,089,479 superseded=220,811
2026-12-16 11:21:54,936 FINANCE_OUTCOME applied 1884
2026-12-16 11:21:54,937 FINANCE_OUTCOME unmatched 5
2026-12-16 11:21:54,938 FINANCE_OUTCOME duplicate 2
2026-12-16 11:21:54,939 END orders and Finance seconds=87.0
2026-12-16 11:21:54,940 START reconciliation
2026-12-16 11:22:22,913 Reconciliation count rows rows=56
2026-12-16 11:22:25,132 RAW_VS_RECON source=legacy_clickstream raw=35,338,244 accounted=35,338,244
2026-12-16 11:22:29,144 RAW_VS_RECON source=platform_clickstream raw=72,585,144 accounted=72,585,144
2026-12-16 11:22:29,225 RAW_VS_RECON source=legacy_orders raw=1,594,772 accounted=1,594,772
2026-12-16 11:22:29,289 RAW_VS_RECON source=platform_orders raw=3,715,518 accounted=3,715,518
2026-12-16 11:22:29,432 RAW_VS_RECON source=finance_corrections raw=1,891 accounted=1,891
2026-12-16 11:22:43,385 Source exception rows rows=430,078
2026-12-16 11:22:43,387 END reconciliation seconds=48.4
2026-12-16 11:22:43,388 START promotion performance
2026-12-16 11:23:21,294 Event minute buckets rows=4,071,418
2026-12-16 11:23:43,936 Promotion performance rows rows=74
2026-12-16 11:23:43,938 END promotion performance seconds=60.5
2026-12-16 11:23:46,123 CURATED_EXPECTED_ROWS clickstream=107,493,310 order_history=5,310,290 corrected_orders=5,089,479 finance_audit=1,891 products=1,200 promotions=74 reconciliation_counts=56 exceptions=430,078 promotion_performance=74
2026-12-16 11:23:46,124 START write iceberg tables
2026-12-16 11:23:46,900 START write fact_clickstream_event
2026-12-16 11:28:30,022 END write fact_clickstream_event seconds=283.1
2026-12-16 11:28:30,208 READBACK table=lake.curated.fact_clickstream_event expected=107,493,310 actual=107,493,310
2026-12-16 11:28:30,209 START write fact_order_line_original
2026-12-16 11:28:47,758 END write fact_order_line_original seconds=17.5
2026-12-16 11:28:47,821 READBACK table=lake.curated.fact_order_line_original expected=5,310,290 actual=5,310,290
2026-12-16 11:28:47,822 START write fact_order_line_corrected
2026-12-16 11:29:01,057 END write fact_order_line_corrected seconds=13.2
2026-12-16 11:29:01,126 READBACK table=lake.curated.fact_order_line_corrected expected=5,089,479 actual=5,089,479
2026-12-16 11:29:01,127 START write finance_correction_audit
2026-12-16 11:29:01,870 END write finance_correction_audit seconds=0.7
2026-12-16 11:29:01,922 READBACK table=lake.curated.finance_correction_audit expected=1,891 actual=1,891
2026-12-16 11:29:01,923 START write dim_product
2026-12-16 11:29:02,143 END write dim_product seconds=0.2
2026-12-16 11:29:02,208 READBACK table=lake.curated.dim_product expected=1,200 actual=1,200
2026-12-16 11:29:02,209 START write dim_promotion
2026-12-16 11:29:02,402 END write dim_promotion seconds=0.2
2026-12-16 11:29:02,458 READBACK table=lake.curated.dim_promotion expected=74 actual=74
2026-12-16 11:29:02,459 START write source_reconciliation_counts
2026-12-16 11:29:04,498 END write source_reconciliation_counts seconds=2.0
2026-12-16 11:29:04,561 READBACK table=lake.curated.source_reconciliation_counts expected=56 actual=56
2026-12-16 11:29:04,562 START write source_exceptions
2026-12-16 11:29:06,096 END write source_exceptions seconds=1.5
2026-12-16 11:29:06,148 READBACK table=lake.curated.source_exceptions expected=430,078 actual=430,078
2026-12-16 11:29:06,150 START write fact_promotion_performance
2026-12-16 11:29:07,754 END write fact_promotion_performance seconds=1.6
2026-12-16 11:29:07,846 READBACK table=lake.curated.fact_promotion_performance expected=74 actual=74
2026-12-16 11:29:07,847 END write iceberg tables seconds=321.7
2026-12-16 11:29:07,848 JOB_SECONDS=1186.3
2026-12-16 11:29:07,854 STATUS=SUCCESS
2026-12-16 11:29:08,665 STATUS=SUCCESS DURATION_SECONDS=1193.3
Excellent. The second full-history run met the 20-minute target.
1. Full rebuild benchmark
Target met
19m 53.3s
Measure	First run	Second run
Duration	20m 27.2s	19m 53.3s
Target	Under 20m	Under 20m
Result	Missed by 27.2s	Met by 6.7s
The second run took 1,193.3 seconds, which is 6.7 seconds below the 1,200-second limit.

Important qualification: this is a successful run, but the margin is very small. We can report that the target was met in the second run, not that the pipeline consistently completes below 20 minutes. We have two measurements, not a robust performance distribution.
2. What the second run confirms
The main timings were:
Stage	Duration
Read sources	50.7s
Clickstream	615.8s
Orders and Finance	87.0s
Reconciliation	48.4s
Promotion performance	60.5s
Iceberg writes	321.7s
The clickstream remains the dominant workload. Its write alone took 283.1 seconds.

We should retain the current implementation for now. The results do not justify risking the working Iceberg layout with speculative changes.
3. Data validation
The second run also confirms:
- 107,923,388 raw clickstream rows processed.
- 429,495 platform resend copies identified, with no missing originals and no payload differences.
- 5,310,290 order-line versions retained.
- 5,089,479 corrected current order lines produced.
- 1,884 Finance corrections applied; 5 unmatched and 2 duplicate.
- All five source reconciliation totals balanced exactly.
- 74 promotion performance rows generated.
- All nine curated tables passed their logged read-back count checks.
Job 04 full rebuild successful
4. Record this benchmark
Use these details in the performance report:
- Run ID: 20261216_110915_b63855
- Dataset: /home/jovyan/data/history
- Spark: 4.1.2
- Duration: 1,193.3 seconds
- Status: SUCCESS
- Full rebuild target: met, by 6.7 seconds
Do not describe the first run as a failure of data processing. It succeeded, but missed the runtime target.
5. Next: validate promotion performance
We can now move on without another full rebuild.

The next task is to validate the persisted fact_promotion_performance output against the agreed definitions and Adwoa's analyst_promo_report.py. We need to check the 74 rows, promotion windows, actual metrics, comparable-window counts, baseline values and any missing baselines.

Let's move to promotion validation. I'll keep the checks focused so we can progress to monthly reprocessing without another long investigation. 

No i said lets reduce it to 15min. That's why you investigated the stages costing us using the spark UI
Worked for 58s
You're right. I lost sight of the actual objective. The goal is to reduce the full rebuild from roughly 20 minutes to 15 minutes, not simply get it under the existing 20-minute limit.

The second run confirms the baseline is 19m53s. We have about 4m53s to remove, and the Spark UI has already shown us where to concentrate.
Where the time is going
Workload	Second run
Clickstream processing	10m16s
Iceberg writes	5m22s
Everything else combined	4m16s
The first two account for about 79% of the runtime.

More specifically:
- Query 3 takes 7.6 minutes materialising the 107.9 million clickstream rows. Its 303 tasks are highly uneven: the median processes 43,059 rows, while the largest processes over 5.3 million.
- Job 113 writes an 8.2 GiB shuffle for the 107.5 million accepted events.
- Job 114 reads that shuffle and writes the Iceberg table in 2.7 minutes. Its 27 tasks are comparatively balanced.
So we should target clickstream partition imbalance and unnecessary work around the clickstream shuffle, while preserving the monthly Iceberg partitioning and the 6 GB resource limit. I won't recommend changing those settings blindly.
The first optimisation I would test
The source scan has 9,199 platform Parquet files, but the clickstream count stage has only 303 tasks. The largest task processes over 5.3 million rows, compared with a median of 43,059.

That points to file grouping and uneven work distribution as a worthwhile tuning target.

I want to test spark.sql.files.openCostInBytes, currently at Spark's default of 4 MiB, at 8 MiB. A higher open-cost estimate makes Spark create more, smaller file-scan partitions. This may distribute the uneven file workloads more evenly across the four available cores.

It is an experiment, not a guaranteed improvement. Too many small tasks can increase scheduling overhead.

I would change only this setting for the first comparison. Keep:
- 4 CPUs and 6 GB RAM.
- The existing 128 MiB maximum file partition size.
- DISK_ONLY persistence.
- The Iceberg monthly partitioning and write distribution.
- All data-quality and reconciliation checks.
One important point: the second run's 7.6-minute Query 3 and 2.7-minute Job 114 are separate costs. We must measure whether this change improves the first without making the write slower. If it doesn't, we revert it.

I found an earlier copy of the Job 04 source in the Library, but it predates the current implementation. I won't give you replacement code based on that older copy. The next step is to apply the setting to the current Spark configuration and run the same full-history benchmark, then compare Query 3's task distribution and total runtime. 

Continue
You're right. The target is 15 minutes, not merely getting below 20.

This second run completed in 19m53.3s, so it saved about 34 seconds against the first run, but it is still roughly 4m53s over the target.

The Spark UI narrows the problem:
Area	Latest evidence
Clickstream processing	10m15.8s
Query 3: initial clickstream materialisation	7.6 min
Job 113: shuffle creation	2.0 min
Job 114: Iceberg write and shuffle read	2.7 min
Job 114 is not showing a major straggler problem: its 27 tasks have a median duration of 25 seconds, maximum 34 seconds, and no shuffle fetch wait. So I would not start by changing Iceberg partitioning or write distribution.

The first experiment should target the uneven clickstream input partitions that feed the cached DataFrame and its later shuffle. We need to verify the active Spark configuration before changing it.
Step 1: Find the active configuration file
Run this in PowerShell:
docker compose exec spark bash -lc "echo '--- Spark defaults files ---'; find /home/jovyan /opt/spark /usr/local/spark -name spark-defaults.conf -type f 2>/dev/null; echo '--- Current file partition settings ---'; grep -RniE 'spark.sql.files.(maxPartitionBytes|openCostInBytes)' /home/jovyan/work /opt/spark/conf /usr/local/spark/conf 2>/dev/null"
Why we're checking first: the UI shows 303 tasks feeding the 107.5 million-row shuffle. The maximum task handles over 5.3 million rows, while the median handles about 43,000. We want to test whether creating more, smaller input partitions reduces that imbalance.
Step 2: The one setting to test
If the active configuration is currently using the default 4 MiB open-cost estimate, change it to:
spark.sql.files.openCostInBytes 8388608
That is 8 MiB. Leave spark.sql.files.maxPartitionBytes at 128 MiB.

This should encourage Spark to create more file-scan partitions. It could improve distribution, but it could also create excessive task overhead. We will judge it by measured results, not assume it works.

Don't start another full run yet. Send me the output from Step 1 so I can identify the correct file and make sure the change will actually reach the Spark application.

Should we rewrite the code taking into account these optimisations we have discovered and want to use
Yes. I think we should now move from isolated configuration tweaks to a deliberate optimisation of Job 04, while preserving all the business rules and validation we've already established.

But I would not rewrite the entire script from scratch. That would introduce unnecessary risk after two successful full-history runs.
What I recommend
Rewrite the expensive sections of the existing 04_build_curated_tables.py, retaining its validated logic and output contract.
Area	Proposed change	Reason
Clickstream source reading	Review file partition sizing and scan distribution	Reduce uneven task workloads
Clickstream normalisation	Project only the columns actually needed downstream	Reduce data carried through transformations and caching
Clickstream persistence	Review the DISK_ONLY cached DataFrame and its reuse	Reduce unnecessary disk I/O without risking memory pressure
Resend validation	Review whether the 429,495 resend checks can be performed more efficiently	Reduce repeated work across 107.9m rows
Clickstream write	Preserve Iceberg hash distribution and monthly partitioning initially	Current output has a reasonable 32 files across 24 months
Validation and logging	Preserve reconciliation, read-back counts and audit checks	Optimisation must not weaken correctness
What must not change
These are already validated decisions:
- Original and corrected order-line history remain separate.
- Finance corrections are applied once and retain their audit outcomes.
- Clickstream resends are excluded from the distinct event fact but accounted for.
- Business timestamps determine event months.
- All nine Iceberg outputs retain their agreed schemas and meanings.
- Source reconciliation must still balance exactly.
- The 4 CPU / 6 GB Spark limit remains unchanged.
How we should approach the rewrite
1. Inspect the current code: identify exactly where unnecessary columns, repeated transformations, scans or materialisations occur.
2. Design the optimised version: make the changes together where they address the same bottleneck, rather than repeatedly changing one setting and rebuilding.
3. Review before execution: compare the proposed code against the current successful implementation and the lab requirements.
4. Run focused correctness checks: confirm the transformations preserve the established results.
5. Run the full benchmark: compare total runtime, individual stage timings, shuffle, spill, task distribution and output counts.
Our target is 15 minutes, with the brief's 20-minute limit still serving as the formal acceptance threshold.

One important distinction: we have identified performance opportunities, not yet proved that every proposed change will improve runtime. We should retain a change only when its measured benefit justifies it.

My recommendation is to produce one carefully reviewed replacement for Job 04, not keep accumulating small patches. We should use the latest successful script as the baseline, not an older copy.

Continue
Worked for a few seconds
Let's do the rewrite in a controlled way.

First, I need the latest successful version of 04_build_curated_tables.py. I don't have access to the live file inside your Docker environment, and the older copy available from previous work predates the changes that produced the successful 11:09 run. Using it as the rewrite baseline could undo validated fixes.

Please upload the current file:

work/jobs/04_build_curated_tables.py

Once you upload it, I'll:
1. Trace the full clickstream path from source reading through normalisation, persistence, resend validation, reconciliation and Iceberg writing.
2. Identify repeated work and unnecessary data movement.
3. Design the optimisation around the actual Spark UI evidence, including the uneven scan tasks and 8.2 GiB shuffle.
4. Preserve all nine output tables, business rules, reconciliation outcomes and validation checks.
5. Give you one complete replacement file, not scattered code patches.
We'll keep the existing version untouched as our rollback copy. Our benchmark will be against the latest successful run, with 15 minutes as the optimisation target.
