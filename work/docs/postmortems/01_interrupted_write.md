# Postmortem — Interrupted write during table publication

**Date:** 19 December 2026  
**Status:** Recovered  
**Incident type:** Controlled recovery rehearsal  
**Environment:** Isolated Iceberg warehouse

## Incident summary

A writer was deliberately terminated while publishing a replacement dataset to an existing Iceberg table.

The purpose was to establish whether an interrupted write could expose incomplete results to Adwoa, whether the pipeline could identify the unfinished publication and whether processing could resume without unnecessary rollback or data loss.

The original table contained 74 records. The replacement contained 250,000 test records.

The writer was terminated after five new Parquet files had been created and before the replacement snapshot became current.

## Timeline

All times are in UTC.

| Time | Event |
|---|---|
| 03:05:28 | Created an isolated environment for the interrupted-write rehearsal. |
| 03:05:39 | Verified the original 74 records and their combined value of 7,400 pesewas. |
| 03:05:40 | Recorded the original table snapshot and terminated the writer after five new data files appeared. |
| 03:05:46 | Confirmed that the publication guard blocked a reader because the interrupted publication remained unresolved. |
| 03:05:49 | Confirmed that the original snapshot remained current. |
| 03:05:51 | Verified that a direct table read returned all original records and their original values. |
| 03:05:51 | Confirmed that no rollback was required. |
| 03:05:56 | Completed the replacement successfully and verified all 250,000 records. |
| 03:05:57 | Removed the temporary rehearsal resources and confirmed successful cleanup. |

## Impact

The interrupted operation created five new data files without publishing a replacement snapshot.

The table continued to expose the previous 74 records. Their combined value remained 7,400 pesewas.

| Measure | Before interruption | After interruption | After recovery |
|---|---:|---:|---:|
| Visible records | 74 | 74 | 250,000 |
| Total value in pesewas | 7,400 | 7,400 | 31,250,000 |
| Incomplete replacement visible | No | No | No |
| Unresolved publication | No | Yes | No |

A reader accessing the table directly after the interruption received the previous committed result. A reader using the publication guard was prevented from accessing the unresolved publication.

Adwoa could therefore have received the previous complete result through a direct table read. She could not have received a partially committed replacement through the tested Iceberg table.

The rehearsal used an isolated environment. Nana's actual promotion figures remained unaffected.

## Detection

The writer terminated before completing its publication.

The pipeline had recorded the original table snapshot and the table being written before the interruption occurred.

The unresolved publication prevented subsequent guarded operations from proceeding automatically.

Inspection of the table history showed that the current snapshot still matched the version recorded before publication.

| Table state | Snapshot ID |
|---|---|
| Before interruption | `5322139303385945074` |
| After interruption | `5322139303385945074` |
| After successful retry | `6711894546362043764` |

The unchanged snapshot established that the new data files had not become part of a committed table version.

An exact comparison of the original records confirmed that their contents were unchanged.

## Recovery

The recovery followed these steps.

1. Confirmed that the interrupted writer had stopped.
2. Inspected the unfinished publication.
3. Compared the current snapshot with the original snapshot.
4. Verified the original records and their combined value.
5. Confirmed that rollback was unnecessary.
6. Resolved the pending publication after confirming the original state.
7. Retried the replacement operation.
8. Verified the replacement records and their combined value.
9. Confirmed that the new snapshot was current.
10. Removed the temporary rehearsal resources.

The successful retry published 250,000 records with a combined value of 31,250,000 pesewas.

## Runbook review

### What worked

- Recording the original snapshot made it possible to establish whether the interrupted write had committed.
- The publication guard prevented unresolved output from being treated as verified.
- The table history distinguished newly created files from a completed publication.
- Checking individual records alongside the total value provided stronger confirmation than a row count alone.
- The recovery procedure allowed the original state to be confirmed without an unnecessary rollback.

### What required clarification

The recovery procedure needed to distinguish an interrupted write before snapshot commit from an interruption after one or more tables had already committed.

The existence of new data files alone could lead an operator to assume that a replacement had been published.

The procedure also needed to distinguish temporary processing data from abandoned Iceberg data files because the two require different cleanup methods.

These distinctions have been incorporated into the recovery runbook.

## Contributing factors

The incident was triggered by deliberate process termination.

Several characteristics of the processing environment influenced the outcome.

- Data files can be written before a new table snapshot becomes current.
- Abrupt termination can prevent normal application cleanup from running.
- The operating system can release a process lock while an unresolved publication record remains.
- A complete batch publication can involve several independently committed tables.

The last point means that a successful single-table recovery does not establish consistency across an entire interrupted multi-table publication.

## Follow-up actions

- Retained the interrupted-write rehearsal as a repeatable recovery test.
- Documented the distinction between committed snapshots and uncommitted files.
- Documented when rollback is required and when confirmation of the unchanged state is sufficient.
- Included checks for independently committed tables in the recovery procedure.
- Documented the behaviour of cached intermediate data following abrupt termination.
- Included separate cleanup procedures for temporary processing data and abandoned Iceberg files.
- Retained the requirement to verify the recovered business results before resuming reporting.

## Final outcome

The interrupted writer did not publish an incomplete replacement.

The previous committed records remained correct and readable through the table. The publication guard blocked normal access until the unfinished operation was reviewed.

Recovery completed without rollback, the replacement records passed validation and the isolated environment was cleaned up successfully.