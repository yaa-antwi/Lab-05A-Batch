
#!/usr/bin/env python3
"""Read-only inspection of the existing row-level reconciliation table."""

import sys
from pathlib import Path

WORK_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORK_ROOT))

from common.spark_session import build_spark_session, stop_spark_session

TABLE = "lake.curated.source_reconciliation"


def main():
    spark = build_spark_session(
        "KloudKart-05A-InspectReconciliation"
    )

    try:
        if not spark.catalog.tableExists(TABLE):
            raise ValueError(f"Table does not exist: {TABLE}")

        reconciliation = spark.table(TABLE)

        print("\nTOTAL ROWS")
        print(f"{reconciliation.count():,}")

        print("\nROWS BY SOURCE AND OUTCOME")
        (
            reconciliation
            .groupBy("source_name", "outcome")
            .count()
            .orderBy("source_name", "outcome")
            .show(200, truncate=False)
        )

        print("\nNULL COUNTS")
        reconciliation.selectExpr(
            "SUM(CASE WHEN source_name IS NULL THEN 1 ELSE 0 END) AS null_source_name",
            "SUM(CASE WHEN source_key IS NULL THEN 1 ELSE 0 END) AS null_source_key",
            "SUM(CASE WHEN outcome IS NULL THEN 1 ELSE 0 END) AS null_outcome",
            "SUM(CASE WHEN reason IS NULL THEN 1 ELSE 0 END) AS null_reason",
            "SUM(CASE WHEN source_fingerprint IS NULL THEN 1 ELSE 0 END) AS null_source_fingerprint",
            "SUM(CASE WHEN business_month IS NULL THEN 1 ELSE 0 END) AS null_business_month",
        ).show(truncate=False)

        print("\nSAMPLE RECORDS")
        reconciliation.show(20, truncate=False)

    finally:
        stop_spark_session(spark)


if __name__ == "__main__":
    main()
