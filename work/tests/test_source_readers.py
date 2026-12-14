"""Integration checks for the shared Kloud Kart source readers.

Run: python work/tests/test_source_readers.py
"""

import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from common.source_readers import read_all_sources, read_clickstream
from common.spark_session import build_spark_session
from data_factory import write_tiny_dataset


def test_all_sources_are_read_with_expected_names_and_counts():
    with tempfile.TemporaryDirectory() as folder:
        data_root = Path(folder) / "data"
        write_tiny_dataset(data_root)

        spark = build_spark_session(
            "test_source_readers",
            master="local[1]",
        )

        try:
            datasets = read_all_sources(spark, data_root)

            expected_names = {
                "legacy_clickstream",
                "platform_clickstream",
                "legacy_orders",
                "platform_orders",
                "products",
                "promotions",
                "finance_corrections",
            }

            assert set(datasets) == expected_names

            expected_counts = {
                "legacy_clickstream": 3,
                "platform_clickstream": 3,
                "legacy_orders": 3,
                "platform_orders": 3,
            }

            for name, expected_count in expected_counts.items():
                actual_count = datasets[name].count()

                assert actual_count == expected_count, (
                    f"{name}: expected {expected_count} records, "
                    f"found {actual_count}"
                )

            for name, dataframe in datasets.items():
                assert "source_file" in dataframe.columns, (
                    f"{name} is missing source_file"
                )

                assert dataframe.filter(
                    dataframe.source_file.isNull()
                ).count() == 0, (
                    f"{name} contains records without source_file"
                )

        finally:
            spark.stop()


def test_unknown_clickstream_type_is_rejected():
    try:
        read_clickstream(
            spark=None,
            source_type="unknown",
            data_root="/unused",
        )
    except ValueError as error:
        assert "Unknown clickstream source type" in str(error)
    else:
        raise AssertionError(
            "An unknown clickstream type was accepted"
        )


if __name__ == "__main__":
    checks = [
        test_all_sources_are_read_with_expected_names_and_counts,
        test_unknown_clickstream_type_is_rejected,
    ]

    for check in checks:
        check()
        print(f"PASS {check.__name__}")
