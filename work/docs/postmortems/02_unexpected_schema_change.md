# Postmortem — Unexpected change to an order export

**Date:** 19 December 2026  
**Status:** Detected and contained  
**Incident type:** Controlled schema-change rehearsal

## Incident summary

A new platform order export contained a renamed discount column. The expected column, `discount_ghs`, had been replaced with `discount_amount`.

Both columns used the same decimal data type and precision. The change could therefore appear harmless while introducing uncertainty about the meaning and currency of the discount.

The pipeline rejected the incompatible export during source validation before processing the order records.

## Timeline

All times are in UTC.

| Time | Event |
|---|---|
| 04:14:03 | Recorded the start of the rehearsal. |
| 04:14:18 | The processing container started its initialisation. |
| 04:14:20 | The schema-change test began execution. |
| 04:14:21.750 | The simulated curated build started. |
| 04:14:21.752 | Source validation detected the missing and unexpected columns and stopped processing. |
| 04:14:37 | Recorded the completion of the rehearsal after the test passed. |

The schema incompatibility was detected during the initial validation step.

## Impact

The discount column contributes directly to the calculation of sales after discounts.

The calculation uses the following relationship.

Sales after discounts = (quantity × unit price) − discount

If the renamed column had been ignored and the missing discount treated as zero, the affected order lines could have overstated sales by the value of their omitted discounts.

This could have affected:

- Historical sales totals.
- Promotion revenue calculations.
- Comparisons between promotional and ordinary trading periods.
- Finance reconciliation.
- Recommendations about which promotions to repeat.

The controlled rehearsal used temporary order exports. Processing stopped before the order transformation stage began.

Nana's historical reporting figures were unaffected.

The potential financial impact of a corresponding real export cannot be quantified without knowing the affected records and their discount values.

## Detection

The pipeline compares incoming export schemas against the supported legacy and platform order definitions.

The incoming file failed both supported definitions.

The closest matching definition was the platform order schema.

| Property | Expected | Received |
|---|---|---|
| Column name | `discount_ghs` | `discount_amount` |
| Data type | Decimal | Decimal |
| Precision | 12 | 12 |
| Scale | 2 | 2 |
| Export date | — | 2 October 2025 |

The validation identified both the missing expected column and the newly introduced column.

The application raised a schema contract error and recorded a failed execution status.

The rehearsal also confirmed that:

- The affected export was identified.
- The expected column name was included in the failure message.
- The replacement column name was included in the failure message.
- Processing did not proceed beyond validation.
- The failed operation did not record a successful completion.

Checking column names alongside data types prevented the change from being silently accepted.

## Recovery

The incompatible export was rejected before order processing began.

The rehearsal did not invoke an Iceberg publication, so no rollback was required.

The temporary test exports were removed automatically when the rehearsal completed.

For an equivalent incident involving an incoming production export, processing must remain suspended until the source owner confirms the meaning, currency and effective date of the replacement field.

A corrected export or an explicitly approved schema mapping would then be required before processing could resume.

The existing validation rules were retained because the business meaning of the replacement column had not been established.

The rehearsal demonstrated containment of the schema change. It did not exercise a corrected export through a subsequent full publication.

## Runbook review

### What worked

- The expected source schemas were defined explicitly.
- Validation completed before order processing began.
- The incompatible file was rejected immediately.
- The failure message identified the affected export and both column names.
- The execution status clearly distinguished the rejected operation from a successful run.

### What required clarification

A matching data type does not establish that a renamed financial field has the same business meaning.

The recovery instructions needed to make clear that an operator must confirm the currency, units and interpretation of a replacement field before introducing a mapping.

The instructions also needed to account for the possibility that a new export might be missed by an existing source manifest.

The recovery runbook includes checks for source inventory coverage, schema compatibility and manifest refresh before reprocessing.

## Contributing factors

The incident was introduced through a simulated change to an upstream export.

Several conditions could allow an equivalent change to affect reporting.

- Upstream systems can change column names independently of downstream processing.
- A renamed column can retain the same physical data type while changing its business meaning.
- Automatically merging incompatible schemas can conceal missing required fields.
- Treating missing financial values as zero can produce plausible but incorrect sales figures.
- An outdated source manifest can prevent a newly delivered export from being considered.

The historical transition between storefront platforms makes explicit source-version handling particularly important.

## Follow-up actions

- Implemented explicit schema contracts for the supported order export versions.
- Added a repeatable test containing a valid order export and an incompatible subsequent export.
- Verified that the incompatible export stopped processing before transformation.
- Verified that the failure identified both the missing and replacement column names.
- Verified that the rejected operation produced a single failed terminal status.
- Documented how to investigate renamed columns, confirm business meaning and refresh an outdated source manifest.
- Retained the requirement to validate both existing and newly approved export formats before resuming processing.