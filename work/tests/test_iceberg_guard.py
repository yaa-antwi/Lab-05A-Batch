"""Exercise the guard in a fresh, disposable Hadoop catalog on the lake volume."""
import sys
import tempfile
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import SparkSession, functions as F
from common.iceberg_checks import count_in_month, current_snapshot, other_files, write_frame
from common.write_guard import pipeline_access


def check(root):
    name = "guard_" + uuid4().hex[:12]
    table = f"{name}.sample.orders"
    prefix = f"spark.sql.catalog.{name}"
    spark = (SparkSession.builder.appName("05A isolated write guard test")
             .config(prefix, "org.apache.iceberg.spark.SparkCatalog")
             .config(prefix + ".type", "hadoop")
             .config(prefix + ".warehouse", str(root / "warehouse"))
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        spark.sql(f"CREATE NAMESPACE {name}.sample")
        read = lambda t: current_snapshot(spark, t)
        schema = "order_id long, business_month string"
        data = spark.createDataFrame([(1, "2025-03"), (2, "2025-04")], schema)
        with pipeline_access("initial", folder=root / "guard") as run:
            run.watch([table], read)
            write_frame(run, data, table, create=True, partition="business_month",
                        overwrite=F.lit(True))
            if spark.table(table).count() != 2:
                raise RuntimeError("Initial read-back failed")
            run.finish()
        with pipeline_access("monthly", folder=root / "guard") as run:
            run.watch([table], read)
            try:
                count_in_month(data, "business_month", "2025-03", table)
            except ValueError:
                pass
            else:
                raise RuntimeError("Accepted a mixed-month write")
            before = other_files(spark, table, "business_month", "2025-03")
            if not before:
                raise RuntimeError("Missing April file evidence")
            new = spark.createDataFrame([(3, "2025-03")], schema)
            count_in_month(new, "business_month", "2025-03", table)
            write_frame(run, new, table, overwrite=F.col("business_month") == "2025-03")
            if other_files(spark, table, "business_month", "2025-03") != before:
                raise RuntimeError("April files changed")
            if sorted(map(tuple, spark.table(table).collect())) != [(2, "2025-04"), (3, "2025-03")]:
                raise RuntimeError("Wrong records after month replacement")
            run.finish()
        with pipeline_access("append", folder=root / "guard") as run:
            run.watch([table], read)
            write_frame(run, spark.createDataFrame([(4, "2025-05")], schema),
                        table, append=True)
            if spark.table(table).count() != 3:
                raise RuntimeError("Append verification failed")
            run.finish()
    finally:
        spark.stop()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="05a-test-", dir="/home/jovyan/lake") as folder:
        check(Path(folder))
    print("PASS isolated table creation, monthly overwrite, file isolation and append")
