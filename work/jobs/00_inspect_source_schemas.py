"""Stage 1: print every distinct Parquet schema found in each raw source, as Markdown.

Reads only the file footers (no data), so it is fast and changes nothing.

Usage (inside the spark container; the data folder defaults to DATASET_DIR or the full history):
    python /home/jovyan/work/jobs/00_inspect_source_schemas.py [data folder]
"""
import glob
import sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # so `common` can be imported

import pyarrow.parquet as pq

from common import config

SOURCE_GROUPS = {
    "clickstream, legacy layout": config.CLICKSTREAM_LEGACY_FILES,
    "clickstream, platform layout": config.CLICKSTREAM_PLATFORM_FILES,
    "orders": config.ORDER_FILES,
    "products": config.PRODUCTS_FILE,
}


def describe_schema(schema):
    return "; ".join(f"{field.name}:{field.type}" for field in schema)


def files_per_distinct_schema(file_paths):
    files_by_schema = defaultdict(list)
    for file_path in file_paths:
        schema_text = describe_schema(pq.read_schema(file_path))
        files_by_schema[schema_text].append(file_path)
    return files_by_schema


def read_data_root_from_command_line():
    data_root = sys.argv[1].rstrip("/") if len(sys.argv) > 1 else str(config.DATA_DIR)
    if not Path(data_root).is_dir():
        sys.exit(f"Data folder not found: {data_root}")
    return data_root


def main():
    data_root = read_data_root_from_command_line()
    for group_name, pattern in SOURCE_GROUPS.items():
        file_paths = sorted(glob.glob(f"{data_root}/{pattern}", recursive=True))
        files_by_schema = files_per_distinct_schema(file_paths)
        print(f"\n## {group_name}\n")
        if not file_paths:
            print(f"WARNING: no files matched `{pattern}`. This is not the same as 'no schema changes'.\n")
            continue
        print(f"Files found: {len(file_paths):,}. Distinct schemas: {len(files_by_schema)}.\n")
        for schema_number, (schema_text, group_files) in enumerate(files_by_schema.items(), start=1):
            print(f"Schema {schema_number}: {len(group_files):,} files, "
                  f"first file `{group_files[0].replace(data_root + '/', '')}`\n")
            print("| column | type |\n|---|---|")
            for column in schema_text.split("; "):
                column_name, column_type = column.split(":", 1)
                print(f"| {column_name} | {column_type} |")
            print()


if __name__ == "__main__":
    main()
