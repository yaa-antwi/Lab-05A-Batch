"""Rehearse one interrupted Iceberg overwrite in a disposable local catalog."""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone

SCRIPT = Path(__file__).resolve()
sys.path.insert(0, str(SCRIPT.parents[1]))
from common.write_guard import pipeline_access, confirm_restored, RecoveryRequired
from common.iceberg_checks import current_snapshot, write_frame

TABLE = "rehearsal.curated.sample_orders"
ROWS = 250_000


def log(message):
    print(datetime.now(timezone.utc).isoformat(), message, flush=True)


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def data_files(root):
    return set((root / "warehouse").rglob("*.parquet"))


def verify_rows(spark, expected, label):
    actual = spark.table(TABLE).select("line_id", "amount_pesewas")
    if actual.exceptAll(expected).take(1) or expected.exceptAll(actual).take(1):
        raise RuntimeError(f"Content mismatch at {label}")
    row = actual.groupBy().sum("amount_pesewas").first()
    log(f"{label} EXACT_ROWS=PASS TOTAL_PESEWAS={row[0]}")


def worker(root, mode):
    from pyspark.sql import SparkSession, functions as F
    warehouse = root / "warehouse"
    control = root / "control"
    spark = (SparkSession.builder.appName("05A-Interrupted-Write-" + mode)
             .config("spark.sql.catalog.rehearsal", "org.apache.iceberg.spark.SparkCatalog")
             .config("spark.sql.catalog.rehearsal.type", "hadoop")
             .config("spark.sql.catalog.rehearsal.warehouse", warehouse.as_uri())
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        require(spark.conf.get("spark.sql.catalog.rehearsal.warehouse") == warehouse.as_uri(),
                "Wrong rehearsal warehouse")
        def head(table):
            return current_snapshot(spark, table)

        def orders(n, parts, amount):
            return spark.range(0, n, 1, parts).select(
                F.col("id").alias("line_id"), F.lit(amount).alias("amount_pesewas"))

        original = orders(74, 1, 100)
        replacement = orders(ROWS, 64, 125)
        if mode == "write":
            spark.sql("CREATE NAMESPACE rehearsal.curated")
            with pipeline_access("baseline", folder=control) as run:
                run.watch([TABLE], head)
                write_frame(run, original, TABLE, overwrite=F.lit(True), create=True)
                verify_rows(spark, original, "BEFORE")
                run.finish()
            log(f"BEFORE_MAIN={head(TABLE)}")
            with pipeline_access("interrupted", folder=control) as run:
                run.watch([TABLE], head)
                baseline = [str(path) for path in data_files(root)]
                require(baseline, "No baseline data files")
                (root / "ready").write_text(json.dumps(baseline))
                write_frame(run, replacement, TABLE, overwrite=F.lit(True),
                            write_options={"distribution-mode": "none"})
                raise RuntimeError("Overwrite finished before interruption. Rehearsal inconclusive.")

        record = json.loads((control / "pending.json").read_text())
        require(record["run_id"] == "interrupted" and record["in_flight"] == TABLE,
                "No matching interrupted write")
        old = record["before"][TABLE]
        try:
            with pipeline_access("blocked_reader", read_only=True, folder=control):
                raise RuntimeError("Unverified publication was exposed through the guard")
        except RecoveryRequired:
            log("GUARDED_READER=BLOCKED")

        # This catalog is private to the rehearsal. Inspect as a direct reader.
        spark.sql(f"SELECT made_current_at, snapshot_id, parent_id FROM {TABLE}.history "
                  "ORDER BY made_current_at").show(truncate=False)
        spark.sql(f"SELECT snapshot_id, operation, summary['kk_run_id'] AS writer "
                  f"FROM {TABLE}.snapshots ORDER BY committed_at").show(truncate=False)
        log(f"AFTER_INTERRUPTION_MAIN={head(TABLE)} EXPECTED_MAIN={old}")
        require(head(TABLE) == old and spark.table(TABLE + ".snapshots").count() == 1,
                "A commit occurred. Do not claim a pre-commit interruption.")
        verify_rows(spark, original, "DIRECT_READER_AFTER_INTERRUPTION")
        confirm_restored("interrupted", head, folder=control)
        log("ORIGINAL_HEAD_CONFIRMED=PASS ROLLBACK_NEEDED=False")
        with pipeline_access("retry", folder=control) as run:
            run.watch([TABLE], head)
            write_frame(run, replacement, TABLE, overwrite=F.lit(True),
                        write_options={"distribution-mode": "none"})
            verify_rows(spark, replacement, "RETRY")
            require(head(TABLE) != old, "Retry did not commit")
            run.finish()
        spark.sql(f"SELECT made_current_at, snapshot_id, parent_id FROM {TABLE}.history "
                  "ORDER BY made_current_at").show(truncate=False)
        require(not (control / "pending.json").exists(), "Retry is still pending")
        log(f"RETRY_MAIN={head(TABLE)} VERIFIED_ROWS={ROWS}")
    finally:
        spark.stop()


def interrupt_writer(command, root):
    # Only signal the new process group created for this disposable Spark job.
    writer = subprocess.Popen(command + ["write"], start_new_session=True)
    deadline = time.monotonic() + 240
    try:
        while writer.poll() is None and time.monotonic() < deadline:
            if (root / "ready").exists() and (root / "control/pending.json").exists():
                files = data_files(root)
                previous = set(json.loads((root / "ready").read_text()))
                if any(str(p) not in previous and p.stat().st_size > 0 for p in files):
                    require(os.getpgid(writer.pid) == writer.pid, "Unexpected process group")
                    os.killpg(writer.pid, signal.SIGKILL)
                    require(writer.wait(timeout=30) == -signal.SIGKILL, "Interruption not confirmed")
                    log(f"WRITER_INTERRUPTED=SIGKILL PARQUET_FILES_AT_STOP={len(files)}")
                    return
            time.sleep(0.02)
        raise RuntimeError(f"Writer exited or timed out before confirmed interruption, rc={writer.poll()}")
    finally:
        if writer.poll() is None:
            os.killpg(writer.pid, signal.SIGKILL)
            writer.wait(timeout=30)


def main():
    with tempfile.TemporaryDirectory(prefix="kk05a-drill-", dir="/tmp") as tmp:
        root = Path(tmp)
        log(f"DISPOSABLE_ROOT={root}")
        cmd = ["spark-submit", "--master", "local[2]", "--conf", "spark.eventLog.enabled=false",
               "--conf", "spark.ui.enabled=false", "--conf", "spark.ui.showConsoleProgress=false",
               str(SCRIPT), str(root)]
        interrupt_writer(cmd, root)
        subprocess.run(cmd + ["review"], check=True, timeout=300)
    require(not root.exists(), "Disposable folder still exists")
    log("DISPOSABLE_CLEANUP=PASS STATUS=SUCCESS")


if __name__ == "__main__":
    if len(sys.argv) == 1:
        main()
    else:
        folder = Path(sys.argv[1]).resolve()
        require(folder.parent == Path("/tmp") and folder.name.startswith("kk05a-drill-")
                and folder.is_dir() and sys.argv[2:] in (["write"], ["review"]),
                "Invalid worker invocation")
        worker(folder, sys.argv[2])
