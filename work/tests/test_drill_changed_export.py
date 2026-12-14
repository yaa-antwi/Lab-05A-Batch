"""The changed-export drill, end to end as far as the pipeline exists today.

A new orders file arrives with a renamed column. The contract check must stop
the run, and the run log must say FAILED and name the file and the column.
The "nothing is committed to a table" part is added when job 02 exists.

Run: python work/tests/test_drill_changed_export.py
"""

import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.export_contract import (
    SchemaContractError,
    group_files_by_contract,
)
from common.run_logging import run_log
from data_factory import write_tiny_file


def test_changed_export_stops_the_run_and_the_log_says_why():
    with tempfile.TemporaryDirectory() as folder:
        orders_folder = Path(folder) / "orders"

        good_file = (
            orders_folder
            / "export_date=2025-09-02"
            / "part-00000.parquet"
        )

        changed_file = (
            orders_folder
            / "export_date=2025-10-02"
            / "part-00000.parquet"
        )

        write_tiny_file(good_file, "orders_platform")

        write_tiny_file(
            changed_file,
            "orders_platform",
            changes={
                "rename": {
                    "discount_ghs": "discount_amount"
                }
            },
        )

        log_folder = Path(folder) / "logs"
        rows_processed = []

        try:
            with run_log(
                "build_curated_tables",
                log_folder=log_folder,
            ):
                group_files_by_contract(
                    [str(good_file), str(changed_file)],
                    ["orders_legacy", "orders_platform"],
                )

                rows_processed.append(
                    "would start processing here"
                )

        except SchemaContractError:
            pass
        else:
            raise AssertionError(
                "The changed export was not stopped"
            )

        assert rows_processed == [], (
            "Processing started after a bad export"
        )

        log_files = list(log_folder.glob("*.log"))

        assert len(log_files) == 1, (
            "Expected exactly one run log"
        )

        text = log_files[0].read_text(encoding="utf-8")

        assert text.count("STATUS=") == 1
        assert "STATUS=FAILED" in text
        assert "STATUS=SUCCESS" not in text

        assert "export_date=2025-10-02" in text, (
            "The log does not name the changed file"
        )

        assert "discount_ghs" in text
        assert "discount_amount" in text, (
            "The log does not identify the renamed column"
        )


if __name__ == "__main__":
    test_changed_export_stops_the_run_and_the_log_says_why()
    print(
        "PASS test_changed_export_stops_the_run_and_the_log_says_why"
    )
