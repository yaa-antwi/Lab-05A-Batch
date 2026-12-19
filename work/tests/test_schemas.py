"""Check that every contract reads back the exact values written.

This tests Spark reading with explicit schemas. Source contract validation
is tested separately in test_extract_contract.py.

Run from the project root with the Spark service running.
    docker compose exec -T spark spark-submit /home/jovyan/work/tests/test_schemas.py
"""

import sys
import tempfile
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from pyspark.sql import functions as F

from common.schemas import SOURCE_CONTRACTS, spark_schema
from common.spark_session import build_spark_session
from data_factory import EXPECTED_TEXT, write_tiny_file


def check_contract_reads_back_written_values(spark, contract_name, folder):
    """Check column names, row count and values after Spark reads a file."""
    file_path = Path(folder) / f"{contract_name}.parquet"

    write_tiny_file(file_path, contract_name, row_count=3)

    loaded = spark.read.schema(
        spark_schema(contract_name)
    ).parquet(str(file_path))

    columns = SOURCE_CONTRACTS[contract_name]
    expected_names = [name for name, _, _ in columns]

    assert loaded.columns == expected_names, contract_name
    assert loaded.count() == 3, contract_name

    first_row = loaded.select([
        F.col(name).cast("string")
        for name in expected_names
    ]).first()

    for position, (column_name, footer_type, _) in enumerate(columns):
        expected_value = EXPECTED_TEXT[footer_type]

        assert first_row[position] == expected_value, (
            f"{contract_name}.{column_name}: "
            f"read {first_row[position]!r}, "
            f"expected {expected_value!r}"
        )

    print(f"PASS {contract_name}")


def main():
    spark = build_spark_session("test_schemas", master="local[1]")
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    try:
        with tempfile.TemporaryDirectory() as folder:
            for contract_name in SOURCE_CONTRACTS:
                check_contract_reads_back_written_values(
                    spark,
                    contract_name,
                    folder,
                )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
