"""Monthly catalog isolation."""
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import unquote, urlsplit
from uuid import uuid4

from pyspark.sql import SparkSession


def run(root):
    from pyspark.sql import functions as F
    catalog = "probe_" + uuid4().hex
    prefix = "spark.sql.catalog." + catalog
    warehouse = root.resolve() / "warehouse"
    warehouse.mkdir(exist_ok=False)
    namespace = catalog + ".sample"
    table = namespace + ".events"
    spark = (
        SparkSession.builder.appName("Monthly catalog isolation")
        .config(prefix, "org.apache.iceberg.spark.SparkCatalog")
        .config(prefix + ".type", "hadoop")
        .config(prefix + ".warehouse", str(warehouse))
        .getOrCreate()
    )
    try:
        if spark.conf.get(prefix + ".warehouse") != str(warehouse):
            raise RuntimeError("Unexpected test warehouse")
        # Only the temporary catalog receives a namespace and a table.
        spark.sql("SHOW NAMESPACES IN lake").take(1)
        spark.sql(f"CREATE NAMESPACE {namespace}")
        namespaces = spark.sql(f"SHOW NAMESPACES IN {catalog}").take(2)
        if [row[0] for row in namespaces] != ["sample"]:
            raise AssertionError("Expected only the sample namespace in the trial catalog")

        catalogs = spark.sql("SHOW CATALOGS")
        visible = catalogs.where(F.col(catalogs.columns[0]).isin("lake", catalog)).take(2)
        if {row[0] for row in visible} != {"lake", catalog}:
            raise AssertionError("Both catalogs must be visible")

        expected = [("event_001", "page_view"), ("event_002", "cart_add"),
                    ("event_003", "purchase")]
        sample = spark.createDataFrame(
            [(key, None, kind) for key, kind in expected],
            "event_id string, obsolete_field string, event_type string",
        )
        sample.writeTo(table).using("iceberg").create()
        details = spark.sql(f"DESCRIBE TABLE EXTENDED {table}").where("trim(col_name) = 'Location'").take(2)
        locations = [r.data_type for r in details if r.col_name.strip() == "Location"]
        if len(locations) != 1:
            raise RuntimeError("Cannot confirm the test table location")
        uri = urlsplit(locations[0])
        location = Path(unquote(uri.path)).resolve()
        if uri.scheme not in ("", "file") or uri.netloc or warehouse not in location.parents:
            raise RuntimeError("Table location is outside the test warehouse")
        expected_rows = [(key, None, kind) for key, kind in expected]
        actual = spark.table(table).orderBy("event_id").take(4)
        if [tuple(row) for row in actual] != expected_rows:
            raise AssertionError(f"Unexpected read-back rows {actual}")
    finally:
        spark.stop()


if __name__ == "__main__":
    with TemporaryDirectory(prefix="05a-probe-", dir="/home/jovyan/lake") as folder:
        run(Path(folder).resolve())
    print("PASS Monthly catalog isolation")
