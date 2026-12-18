#!/usr/bin/env python3
"""Submit one 05A operation and measure its whole process inside the Spark container."""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from datetime import datetime, timezone

WORK = Path(__file__).resolve().parents[1]
LAKE = Path("/home/jovyan/lake")
JOBS = {
    "full": "04_build_curated_tables.py",
    "manifest": "05_reprocess_month.py",
    "month": "05_reprocess_month.py",
    "verify": "06_build_promotion_performance.py",
}


def arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=JOBS)
    parser.add_argument("period", nargs="?", help="YYYY-MM for month mode")
    parser.add_argument("--apply", action="store_true", help="Commit the selected business month")
    parser.add_argument("--live", action="store_true", help="Use the existing curated warehouse")
    parser.add_argument("--label", choices=["cold", "warm", "trial"], default="trial")
    parser.add_argument("--shuffle", type=int, help="Override Spark SQL shuffle partitions")
    parser.add_argument("--aqe", choices=["true", "false"])
    args = parser.parse_args(argv)
    if args.mode == "month":
        if (not args.period or not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", args.period)
                or not "2024-10" <= args.period <= "2026-09"):
            parser.error("Supply a business month from 2024-10 to 2026-09")
    elif args.apply or args.period:
        parser.error("Only month takes a period or --apply")
    if args.shuffle is not None and args.shuffle <= 0:
        parser.error("Shuffle partitions must be positive")
    return args


def limits():
    root = Path("/sys/fs/cgroup")
    return {name: (root / name).read_text().strip() if (root / name).is_file() else None
            for name in ("cpu.max", "memory.max", "memory.swap.max")}


def pinned(values):
    cpu = (values["cpu.max"] or "").split()
    return (len(cpu) == 2 and cpu[0].isdigit() and cpu[1].isdigit()
            and int(cpu[0]) == 4 * int(cpu[1]) and int(cpu[1]) > 0
            and values["memory.max"] == str(6 * 1024**3) and values["memory.swap.max"] == "0")


def verdict(mode, apply, seconds, succeeded, limits_ok):
    if not succeeded:
        return "FAILED"
    if mode == "month" and not apply:
        return "DRY_RUN"
    if mode not in ("month", "full"):
        return "UNTIMED_TARGET"
    if not limits_ok:
        return "LIMITS_UNCONFIRMED"
    return "UNDER" if seconds < (180 if mode == "month" else 1200) else "MISSED"


def code_hash():
    digest = hashlib.sha256()
    for folder in ("jobs", "common"):
        for path in sorted((WORK / folder).glob("*.py")):
            digest.update(str(path.relative_to(WORK)).encode())
            digest.update(path.read_bytes())
    return digest.hexdigest()


def run(args):
    started = time.monotonic()
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    warehouse = LAKE / ("warehouse" if args.live else "05a-trial/warehouse")
    command = ["spark-submit", "--conf", f"spark.sql.catalog.lake.warehouse={warehouse}"]
    if args.shuffle is not None:
        command += ["--conf", f"spark.sql.shuffle.partitions={args.shuffle}"]
    if args.aqe:
        command += ["--conf", f"spark.sql.adaptive.enabled={args.aqe}"]
    command.append(str(WORK / "jobs" / JOBS[args.mode]))
    if args.mode == "manifest":
        command.append("--prepare-manifest")
    if args.period:
        command.extend(args.period.split("-"))
        if args.apply:
            command.append("--apply")

    report = dict(vars(args), started_utc=stamp, code_sha256=code_hash(),
                  cohort=os.getenv("COHORT"), warehouse=str(warehouse), limits=limits(),
                  command=command, run_id=None, application_id=None)
    out = WORK / "evidence" / "timings"
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"{stamp}.json"
    path.write_text(json.dumps(dict(report, result="STARTED"), indent=2))
    env = dict(os.environ, KK_TRIAL="0" if args.live else "1")
    statuses = []
    try:
        with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                              text=True, errors="replace", env=env) as child:
            for line in child.stdout:
                print(line, end="", flush=True)
                match = re.search(r"JOB=\S+ RUN_ID=(\w+)", line)
                if match:
                    report["run_id"] = match.group(1)
                match = re.search(r"SPARK_APP=(\S+) VERSION=(\S+) SHUFFLE=(\d+) AQE=(\w+)", line)
                if match:
                    report.update(zip(("application_id", "spark", "partitions", "adaptive"), match.groups()))
                statuses.extend(re.findall(r"\bSTATUS=(SUCCESS|FAILED) DURATION_SECONDS=", line))
            rc = child.wait()
    except OSError as error:
        print(error, file=sys.stderr)
        rc = 1
    elapsed = time.monotonic() - started
    passed = bool(rc == 0 and statuses == ["SUCCESS"] and report["run_id"] and report["application_id"])
    result = verdict(args.mode, args.apply, elapsed, passed, pinned(report["limits"]))
    report.update(elapsed_seconds=elapsed, exit_code=rc, result=result)
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(report, indent=2))
    temp.replace(path)
    print(f"ELAPSED={elapsed:.3f}s RESULT={result} EVIDENCE={path}")
    return 0 if passed else 1


def main():
    args = arguments()
    # Reject competing submissions before starting a JVM.
    with (LAKE / "05a-submit.lock").open("a+b") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("BUSY. Submission declined. No Spark process started.", file=sys.stderr)
            return 75
        return run(args)


if __name__ == "__main__":
    sys.exit(main())
