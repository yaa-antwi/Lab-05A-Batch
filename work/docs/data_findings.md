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