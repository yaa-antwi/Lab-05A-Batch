"""Standard-library tests. Run inside Linux, with no Spark or Iceberg writes."""
import json
import multiprocessing as mp
import os
from pathlib import Path
import signal
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common.write_guard import (PipelineBusy, RecoveryRequired, confirm_restored,
                                pipeline_access)
from common.iceberg_checks import current_snapshot, require_history

CTX = mp.get_context("fork")


def compete(index, root, start, done, results):
    # The winner holds the lock until everyone has attempted acquisition.
    start.wait(timeout=60)
    try:
        with pipeline_access(f"job{index}", folder=root) as run:
            run.watch(["orders"], lambda _: "100")
            with run.writing("orders"):
                with (root / "orders.txt").open("a") as out:
                    out.write(f"{os.getpid()}\n")
                results[index] = 1
                done.wait(timeout=60)
            run.finish()
    except PipelineBusy:
        results[index] = 2
        done.wait(timeout=60)


def crash(root):
    with pipeline_access("killed", folder=root) as run:
        run.watch(["orders", "payments"], lambda _: "100")
        with run.writing("orders"):
            os.kill(os.getpid(), signal.SIGKILL)


class Checks(unittest.TestCase):
    def setUp(self):
        # Use a disposable sibling of the real guard if the lake is mounted.
        lake = Path("/home/jovyan/lake")
        tmp = tempfile.TemporaryDirectory(dir=lake if lake.is_dir() else None)
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.pending = self.root / "pending.json"

    def access(self, name="ama", read_only=False):
        return pipeline_access(name, read_only=read_only, folder=self.root)

    def test_100_writers(self):
        n = 100
        start, done = CTX.Barrier(n), CTX.Barrier(n)
        results = CTX.RawArray("i", n)
        workers = [CTX.Process(target=compete, args=(i, self.root, start, done, results))
                   for i in range(n)]
        try:
            for p in workers:
                p.start()
            for p in workers:
                p.join(timeout=70)
                self.assertEqual(p.exitcode, 0)
        finally:
            for p in workers:
                if p.is_alive():
                    p.kill()
                    p.join()
        self.assertEqual(list(results).count(1), 1)
        self.assertEqual(list(results).count(2), 99)
        self.assertEqual(len((self.root / "orders.txt").read_text().splitlines()), 1)
        self.assertEqual(len(list(self.root.glob("*.verified.json"))), 1)
        print("100 simultaneous processes: 1 admitted, 99 busy, 1 test write", flush=True)

    def test_reader_and_writer_exclusion(self):
        with self.access("a", True) as a, self.access("b", True):
            with self.assertRaises(PipelineBusy), self.access():
                self.fail()
            a.watch(["orders"], lambda _: "1")
            with self.assertRaises(RuntimeError), a.writing("orders"):
                self.fail()
        with self.access():
            with self.assertRaises(PipelineBusy), self.access("b", True):
                self.fail()

    def test_partial_write_and_restore(self):
        heads = {"orders": "100", "payments": "200"}
        with self.assertRaisesRegex(ValueError, "payment failed"), self.access("yaa") as run:
            run.watch(heads, heads.get)
            with run.writing("orders"):
                heads["orders"] = "101"
            with run.writing("payments"):
                raise ValueError("payment failed")
        report = json.loads(self.pending.read_text())
        self.assertEqual(report["before"]["orders"], "100")
        self.assertEqual(report["observed_after"]["orders"], "101")
        self.assertEqual(report["in_flight"], "payments")
        for reader in (True, False):
            with self.assertRaises(RecoveryRequired), self.access("ama", reader):
                self.fail()
        heads["orders"] = "102"  # another writer's change
        with self.assertRaises(RecoveryRequired):
            confirm_restored("yaa", heads.get, folder=self.root)
        self.assertEqual(heads["orders"], "102")
        heads["orders"] = "100"
        with self.assertRaises(RecoveryRequired):
            confirm_restored("ama", heads.get, folder=self.root)
        confirm_restored("yaa", heads.get, folder=self.root)
        with self.access():
            self.assertFalse(self.pending.exists())

    def test_kill_in_flight(self):
        p = CTX.Process(target=crash, args=(self.root,))
        p.start()
        p.join(15)
        self.assertEqual(p.exitcode, -signal.SIGKILL)
        self.assertEqual(json.loads(self.pending.read_text())["in_flight"], "orders")
        with self.assertRaises(RecoveryRequired), self.access():
            self.fail()

    def test_stale_head_stops_before_first_write(self):
        heads = {"orders": "100"}
        with self.assertRaisesRegex(RuntimeError, "Snapshot changed"), self.access() as run:
            run.watch(heads, heads.get)
            heads["orders"] = "101"
            with run.writing("orders"):
                self.fail()
        self.assertFalse(self.pending.exists())
        with self.access("retry"):
            pass

    def test_unverified_output_stays_blocked(self):
        with self.assertRaises(RecoveryRequired), self.access() as run:
            run.watch(["orders"], lambda _: "100")
            with run.writing("orders"):
                pass
        with self.assertRaises(RecoveryRequired), self.access("retry"):
            self.fail()

    def test_new_table_and_reused_id(self):
        heads = {}
        with self.access() as run:
            run.watch(["orders"], heads.get)
            with run.writing("orders"):
                heads["orders"] = "1"
            run.finish()
        with self.assertRaises(ValueError), self.access():
            self.fail()
        with self.assertRaises(RuntimeError), run.writing("orders"):
            self.fail()

    def test_head_moves_after_write(self):
        heads = {"orders": "100"}
        with self.assertRaisesRegex(RuntimeError, "Snapshot changed"), self.access() as run:
            run.watch(heads, heads.get)
            with run.writing("orders"):
                heads["orders"] = "101"
            heads["orders"] = "102"
            run.finish()
        self.assertTrue(self.pending.exists())

    def test_overwrite_and_snapshot_ownership(self):
        from common.iceberg_checks import write_frame
        from unittest.mock import Mock, call
        for owner in ("ama", "yaa"):
            folder = self.root / owner
            heads = {"orders": "100"}
            frame = Mock()
            writer = frame.writeTo.return_value
            writer.option.return_value = writer
            writer.overwrite.side_effect = lambda _: heads.update(orders="101")
            rows = frame.sparkSession.table.return_value.where.return_value.selectExpr.return_value
            rows.first.return_value = {"matches": 1, "parent_snapshot": 100, "owner_id": owner}
            if owner == "yaa":
                with self.assertRaisesRegex(RuntimeError, "Unexpected snapshot"), pipeline_access(
                    "ama", folder=folder
                ) as run:
                    run.watch(heads, heads.get)
                    write_frame(run, frame, "orders", overwrite="all")
                self.assertTrue((folder / "pending.json").exists())
                continue
            with pipeline_access("ama", folder=folder) as run:
                run.watch(heads, heads.get)
                write_frame(run, frame, "orders", overwrite="all")
                run.finish()
                self.assertEqual(writer.option.call_args_list, [
                    call("snapshot-property.kk_run_id", "ama"),
                    call("snapshot-property.kk_rules", "business-clock-1-calendar-1"),
                    call("isolation-level", "serializable"),
                    call("validate-from-snapshot-id", "100"),
                ])

    def test_dataset(self):
        require_history("/home/jovyan/data/history")
        with self.assertRaises(ValueError):
            require_history("/home/jovyan/data/dev")

    def test_main_reference(self):
        from unittest.mock import Mock
        spark = Mock()
        spark.catalog.tableExists.return_value = False
        self.assertIsNone(current_snapshot(spark, "orders"))
        spark.catalog.tableExists.return_value = True
        rows = spark.table.return_value.where.return_value.selectExpr.return_value
        rows.first.return_value = {"matches": 1, "sid": 123}
        self.assertEqual(current_snapshot(spark, "orders"), "123")
        spark.table.assert_called_once_with("orders.refs")
        spark.table.return_value.where.assert_called_once_with("name = 'main'")
        rows.first.return_value = {"matches": 0, "sid": None}
        with self.assertRaises(RuntimeError):
            current_snapshot(spark, "orders")


if __name__ == "__main__":
    unittest.main(verbosity=2)
