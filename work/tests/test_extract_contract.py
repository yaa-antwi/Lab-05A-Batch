"""Checks for common/export_contract.py.

Run from the project root:
    python work/tests/test_extract_contract.py
"""

import sys
import tempfile
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from common.export_contract import (
    SchemaContractError,
    check_csv_header,
    group_files_by_contract,
    require_some_files,
)
from common.schemas import SOURCE_CONTRACTS, footer_types
from data_factory import write_tiny_file


ALL_CONTRACTS = list(SOURCE_CONTRACTS)


def first_column_name_and_type(contract_name):
    """Return the first column name and expected footer type."""
    name, footer_type, _spark_type = SOURCE_CONTRACTS[contract_name][0]
    return name, footer_type


def expect_rejection(
    contract_name,
    changes,
    expected_difference,
    allowed=None,
):
    """Check that an invalid file is rejected with the expected difference."""
    with tempfile.TemporaryDirectory() as folder:
        file_path = str(Path(folder) / "changed.parquet")

        write_tiny_file(
            Path(file_path),
            contract_name,
            changes=changes,
        )

        try:
            group_files_by_contract(
                [file_path],
                allowed if allowed is not None else ALL_CONTRACTS,
            )
        except SchemaContractError as error:
            assert error.file_path == file_path, (
                f"Wrong file named: {error.file_path}"
            )
            assert expected_difference in error.differences, (
                f"Expected {expected_difference!r} "
                f"in {error.differences}"
            )
        else:
            raise AssertionError(
                f"{contract_name} with {changes} was accepted silently"
            )


def test_every_contract_accepts_its_own_file():
    """Every valid source contract should accept its matching file."""
    with tempfile.TemporaryDirectory() as folder:
        for contract_name in ALL_CONTRACTS:
            file_path = str(
                Path(folder) / f"{contract_name}.parquet"
            )

            write_tiny_file(Path(file_path), contract_name)

            grouped = group_files_by_contract(
                [file_path],
                ALL_CONTRACTS,
            )

            assert grouped[contract_name] == [file_path], contract_name
            assert all(
                files == []
                for name, files in grouped.items()
                if name != contract_name
            ), contract_name


def test_no_two_contracts_have_identical_footers():
    """Contracts must differ by column names, types or column order."""
    footers = [
        tuple(footer_types(name).items())
        for name in ALL_CONTRACTS
    ]

    assert len(set(footers)) == len(footers), (
        "Two contracts are indistinguishable"
    )


def test_every_contract_rejects_a_dropped_column():
    """A missing column must be rejected."""
    for contract_name in ALL_CONTRACTS:
        column_name, footer_type = first_column_name_and_type(
            contract_name
        )

        expect_rejection(
            contract_name,
            {"drop": [column_name]},
            f"missing column {column_name} (expected {footer_type})",
        )


def test_every_contract_rejects_a_retyped_column():
    """A column with the wrong data type must be rejected."""
    for contract_name in ALL_CONTRACTS:
        column_name, footer_type = first_column_name_and_type(
            contract_name
        )

        new_type = "int64" if footer_type != "int64" else "string"

        expect_rejection(
            contract_name,
            {"retype": {column_name: new_type}},
            f"column {column_name} is {new_type}, expected {footer_type}",
        )


def test_every_contract_rejects_a_renamed_column():
    """A renamed column must be rejected."""
    for contract_name in ALL_CONTRACTS:
        column_name, footer_type = first_column_name_and_type(
            contract_name
        )

        expect_rejection(
            contract_name,
            {"rename": {column_name: "renamed_column"}},
            f"missing column {column_name} (expected {footer_type})",
        )


def test_every_contract_rejects_a_new_column():
    """An unexpected additional column must be rejected."""
    for contract_name in ALL_CONTRACTS:
        expect_rejection(
            contract_name,
            {"add": ["surprise_column"]},
            "new column surprise_column (string)",
        )


def test_a_file_is_not_accepted_under_a_contract_that_is_not_allowed():
    """A platform export must not pass as a legacy export."""
    expect_rejection(
        "orders_platform",
        {},
        "column customer_id is string, expected int64",
        allowed=["orders_legacy"],
    )


def test_unreadable_and_empty_files_are_rejected_with_their_path():
    """Unreadable and empty Parquet files must raise a clear error."""
    with tempfile.TemporaryDirectory() as folder:
        test_files = [
            ("garbage.parquet", b"this is not parquet"),
            ("empty.parquet", b""),
        ]

        for file_name, content in test_files:
            file_path = str(Path(folder) / file_name)
            Path(file_path).write_bytes(content)

            try:
                group_files_by_contract([file_path], ALL_CONTRACTS)
            except SchemaContractError as error:
                assert error.file_path == file_path
                assert "cannot be read" in str(error)
            else:
                raise AssertionError(f"{file_name} was accepted")


def test_a_source_with_no_files_stops_the_run():
    """An empty source file list must raise an error."""
    try:
        require_some_files([], "orders/**/*.parquet")
    except SchemaContractError as error:
        assert "orders/**/*.parquet" in str(error)
    else:
        raise AssertionError("An empty source was accepted")


def test_csv_header_must_match_exactly():
    """CSV headers must match the expected names and order."""
    expected = [
        "order_id",
        "line_no",
        "correct_discount_ghs",
    ]

    with tempfile.TemporaryDirectory() as folder:
        good_file = Path(folder) / "good.csv"

        good_file.write_text(
            "order_id,line_no,correct_discount_ghs\r\n"
            "x,1,2.00\r\n",
            encoding="utf-8",
        )

        check_csv_header(str(good_file), expected)

        invalid_headers = [
            "order_id,line_no,corrected_discount",
            "order_id,line_no",
            "line_no,order_id,correct_discount_ghs",
            "order_id,line_no,correct_discount_ghs,extra",
        ]

        for header in invalid_headers:
            bad_file = Path(folder) / "bad.csv"
            bad_file.write_text(
                header + "\r\nx,1,2.00\r\n",
                encoding="utf-8",
            )

            try:
                check_csv_header(str(bad_file), expected)
            except SchemaContractError as error:
                assert error.file_path == str(bad_file)
                assert error.differences, header
            else:
                raise AssertionError(
                    f"Header {header!r} was accepted"
                )

        missing_file = Path(folder) / "missing.csv"

        try:
            check_csv_header(str(missing_file), expected)
        except SchemaContractError as error:
            assert "cannot be read" in str(error)
        else:
            raise AssertionError("A missing CSV was accepted")


if __name__ == "__main__":
    checks = [
        test_every_contract_accepts_its_own_file,
        test_no_two_contracts_have_identical_footers,
        test_every_contract_rejects_a_dropped_column,
        test_every_contract_rejects_a_retyped_column,
        test_every_contract_rejects_a_renamed_column,
        test_every_contract_rejects_a_new_column,
        test_a_file_is_not_accepted_under_a_contract_that_is_not_allowed,
        test_unreadable_and_empty_files_are_rejected_with_their_path,
        test_a_source_with_no_files_stops_the_run,
        test_csv_header_must_match_exactly,
    ]

    for check in checks:
        check()
        print(f"PASS {check.__name__}")

    print(f"\nAll {len(checks)} checks passed.")
