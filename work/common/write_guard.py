"""Local, cooperative publication guard for the shared 05A Docker lake volume."""
import fcntl
import json
import os
import re
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

CONTROL = Path("/home/jovyan/lake/05a-control")
if os.getenv("KK_TRIAL") == "1":
    CONTROL = CONTROL / "trial"


class PipelineBusy(RuntimeError):
    """Another run holds an incompatible lock. No work was accepted."""


class RecoveryRequired(RuntimeError):
    """An earlier publication has no verified completion."""


def _sync_dir(folder):
    fd = os.open(folder, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _save(path, data):
    # Only one writer owns the lock. Replace the whole record in one rename.
    tmp = path.with_suffix(".tmp")
    with tmp.open("w", encoding="utf-8") as out:
        json.dump(data, out, indent=2, sort_keys=True)
        out.flush()
        os.fsync(out.fileno())
    os.replace(tmp, path)
    _sync_dir(path.parent)


@contextmanager
def _lock(folder, read_only):
    folder.mkdir(parents=True, exist_ok=True)
    mode = fcntl.LOCK_SH if read_only else fcntl.LOCK_EX
    # Never delete this file. Closing its descriptor releases the kernel lock.
    with (folder / "curated.lock").open("a+b") as handle:
        try:
            fcntl.flock(handle, mode | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise PipelineBusy("05A busy. No run queued. Retry after the active run.") from exc
        yield


@contextmanager
def pipeline_access(run_id, *, read_only=False, folder=CONTROL):
    """Acquire before Spark starts. A dry run takes a shared reader lock."""
    if not re.fullmatch(r"[A-Za-z0-9_-]+", run_id):
        raise ValueError("Invalid run ID")
    with _lock(folder, read_only):
        pending = folder / "pending.json"
        if pending.exists():
            raise RecoveryRequired(f"Unfinished 05A publication. Inspect {pending} first.")
        if (folder / f"{run_id}.verified.json").exists():
            raise ValueError(f"Run ID already published: {run_id}")
        run = Publication(run_id, pending, read_only)
        try:
            yield run
            if run.started and not run.finished:
                raise RecoveryRequired("Writes started without verified completion")
        finally:
            run.closed = True


class Publication:
    """The caller supplies a fresh table-head lookup and validates business results."""

    def __init__(self, run_id, pending, read_only):
        self.run_id, self.pending, self.read_only = run_id, pending, read_only
        self.pid = os.getpid()
        self.closed = self.started = self.finished = False
        self.head = None

    def _check_owner(self):
        if self.closed or self.finished or os.getpid() != self.pid:
            raise RuntimeError("This run no longer owns the guard")

    def watch(self, tables, head):
        """Capture current snapshot IDs before reading inputs or starting writes."""
        self._check_owner()
        if self.head is not None:
            raise RuntimeError("Snapshot baseline already captured")
        self.head = head
        self.expected = {table: head(table) for table in tables}
        if not self.expected:
            raise ValueError("No tables to watch")
        self.record = dict(run_id=self.run_id, pid=self.pid,
                           started_utc=datetime.now(timezone.utc).isoformat(),
                           before=self.expected.copy(), observed_after={}, in_flight=None)
        return self.expected.copy()

    def _check_head(self, table):
        actual = self.head(table)
        if actual != self.expected[table]:
            raise RuntimeError(f"Snapshot changed for {table}: expected "
                               f"{self.expected[table]}, observed {actual}")

    @contextmanager
    def writing(self, table):
        """Persist intent before a mutation and the observed head after it."""
        self._check_owner()
        if self.read_only or self.head is None or table not in self.expected:
            raise RuntimeError(f"Write outside declared scope: {table}")
        if self.record["in_flight"] is not None:
            raise RecoveryRequired("Previous write has not completed")
        self._check_head(table)
        self.record["in_flight"] = table
        _save(self.pending, self.record)
        self.started = True
        yield
        self._check_owner()
        after = self.head(table)
        if after is None:
            raise RuntimeError(f"Missing table after write: {table}")
        self.expected[table] = after
        self.record["observed_after"][table] = after
        self.record["in_flight"] = None
        _save(self.pending, self.record)

    def finish(self):
        """Call only after all read-backs and cross-table validations succeed."""
        self._check_owner()
        if self.head is None or self.record["in_flight"] is not None:
            raise RecoveryRequired("Missing baseline or unresolved write")
        for table in self.expected:
            self._check_head(table)
        if self.started:
            folder = self.pending.parent
            os.replace(self.pending, folder / f"{self.run_id}.verified.json")
            _sync_dir(folder)
        self.finished = True
        return self.expected.copy()


def confirm_restored(run_id, head, *, folder=CONTROL):
    """After manual recovery and reconciliation, require all original heads.

    Never issue a rollback, delete a table or accept a different run's marker.
    """
    with _lock(folder, False):
        pending = folder / "pending.json"
        record = json.loads(pending.read_text(encoding="utf-8"))
        if record["run_id"] != run_id or not record["before"]:
            raise RecoveryRequired("Run ID or original snapshot list is invalid")
        for table, original in record["before"].items():
            if head(table) != original:
                raise RecoveryRequired(f"{table} differs from its original state")
        os.replace(pending, folder / f"{run_id}.restored.json")
        _sync_dir(folder)
