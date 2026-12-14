"""Validate source export schemas and CSV headers."""

import csv
from collections import Counter

import pyarrow.parquet as pq

from common.schemas import footer_types


class SchemaContractError(ValueError):
    """A source file does not match an allowed export contract."""

    def __init__(
        self,
        message,
        file_path=None,
        differences=None,
        closest_contract=None,
    ):
        super().__init__(message)
        self.file_path = file_path
        self.differences = differences or []
        self.closest_contract = closest_contract


def read_footer_types(file_path):
    """Read ordered column names and types from a Parquet footer."""

    try:
        schema = pq.read_schema(file_path)
    except Exception as error:
        raise SchemaContractError(
            f"{file_path} cannot be read as a Parquet file: {error}",
            file_path=str(file_path),
        ) from error

    return [
        (field.name, str(field.type))
        for field in schema
    ]


def describe_differences(actual_types, expected_types):
    """Describe missing, unexpected, duplicated, retyped and reordered columns."""

    actual_names = [name for name, _ in actual_types]
    expected_names = [name for name, _ in expected_types]

    actual_counts = Counter(actual_names)
    expected_counts = Counter(expected_names)

    differences = []

    # Detect duplicate column names.
    for name, count in actual_counts.items():
        if count > 1:
            differences.append(
                f"duplicate column {name} appears {count} times"
            )

    for name, count in expected_counts.items():
        if count > 1:
            differences.append(
                f"expected contract contains duplicate column {name}"
            )

    actual = dict(actual_types)
    expected = dict(expected_types)

    # Check expected columns and their types.
    for column_name, expected_type in expected_types:
        if column_name not in actual:
            differences.append(
                f"missing column {column_name} (expected {expected_type})"
            )
        elif actual[column_name] != expected_type:
            differences.append(
                f"column {column_name} is {actual[column_name]}, "
                f"expected {expected_type}"
            )

    # Check for unexpected columns.
    for column_name, actual_type in actual_types:
        if column_name not in expected:
            differences.append(
                f"new column {column_name} ({actual_type})"
            )

    # Check column order when the same columns are present.
    if (
        actual_counts == expected_counts
        and actual_names != expected_names
    ):
        differences.append(
            f"column order is {actual_names}, expected {expected_names}"
        )

    return differences


def require_some_files(file_paths, source_description):
    """Stop when an expected source contains no files."""

    if not file_paths:
        raise SchemaContractError(
            f"No files found for {source_description}"
        )


def group_files_by_contract(file_paths, allowed_contract_names):
    """Group Parquet files by their exact allowed source contract."""

    file_paths = list(file_paths)
    contract_names = list(allowed_contract_names)

    if not file_paths:
        raise SchemaContractError(
            "No Parquet files were provided for schema validation."
        )

    if not contract_names:
        raise SchemaContractError(
            "No allowed source contracts were provided."
        )

    expected_contracts = {
        name: list(footer_types(name).items())
        for name in contract_names
    }

    files_by_contract = {
        name: [] for name in contract_names
    }

    for file_path in file_paths:
        actual_types = read_footer_types(file_path)

        for contract_name, expected_types in expected_contracts.items():
            if actual_types == expected_types:
                files_by_contract[contract_name].append(file_path)
                break

        else:
            closest_contract = min(
                contract_names,
                key=lambda name: len(
                    describe_differences(
                        actual_types,
                        expected_contracts[name],
                    )
                ),
            )

            differences = describe_differences(
                actual_types,
                expected_contracts[closest_contract],
            )

            raise SchemaContractError(
                f"{file_path} matches no allowed contract "
                f"{contract_names}. Closest is {closest_contract}: "
                + "; ".join(differences),
                file_path=str(file_path),
                differences=differences,
                closest_contract=closest_contract,
            )

    return files_by_contract


def check_csv_header(csv_path, expected_columns):
    """Require an exact CSV header match, including column order."""

    try:
        with open(
            csv_path,
            newline="",
            encoding="utf-8-sig",
        ) as csv_file:
            actual_columns = next(csv.reader(csv_file), [])

    except (OSError, UnicodeError, csv.Error) as error:
        raise SchemaContractError(
            f"{csv_path} cannot be read: {error}",
            file_path=str(csv_path),
        ) from error

    expected_columns = list(expected_columns)

    if actual_columns != expected_columns:
        differences = [
            f"header is {actual_columns}, expected {expected_columns}"
        ]

        raise SchemaContractError(
            f"{csv_path} has an unexpected CSV header: "
            + differences[0],
            file_path=str(csv_path),
            differences=differences,
        )
