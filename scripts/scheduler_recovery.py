"""Corrupt one published interval and let the running Airflow scheduler recover it."""

import argparse
import hashlib
import json
import subprocess
import time
from pathlib import Path

DAG = "search_quality_monitoring"
# Unpausing also starts the latest scheduled interval, so select the backfill run only.
QUERY = """
import json, sqlite3
db = sqlite3.connect("file:/airflow/airflow.db?mode=ro", uri=True)
tasks = db.execute(
    "SELECT task_id, state, try_number FROM task_instance WHERE dag_id = ? "
    "AND run_id LIKE 'backfill__%'", ["{dag}"]
).fetchall()
runs = db.execute("SELECT run_id, state FROM dag_run WHERE dag_id = ? "
    "AND run_id LIKE 'backfill__%'", ["{dag}"]).fetchall()
pending = db.execute("SELECT count(*) FROM backfill WHERE completed_at IS NULL").fetchone()[0]
print(json.dumps(dict(open_backfills=pending, tasks={{t: [s, n] for t, s, n in tasks}}, runs=dict(runs))))
""".format(dag=DAG)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--day", required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    base = ["docker", "compose", "--project-name", args.project, "exec", "-T", "airflow"]
    started = time.monotonic()
    timeline = []

    def state():
        done = subprocess.run([*base, "python", "-c", QUERY], capture_output=True, check=True)
        return json.loads(done.stdout)

    def wait(name, ready, timeout=360):
        deadline = time.monotonic() + timeout
        while True:
            current = state()
            if ready(current):
                seconds = round(time.monotonic() - started, 1)
                timeline.append(dict(event=name, seconds=seconds, **current))
                return current
            if time.monotonic() > deadline:
                raise TimeoutError(f"{name}: {current}")
            time.sleep(2)

    def finished(current):
        return set(current["runs"].values()) == {"success"}

    report = args.data / "reports" / f"{args.day}.json"
    clean = args.data / "clean" / f"{args.day}.parquet"
    corrupt = args.data / "raw" / args.day / "truncated.parquet"
    # Airflow allows one open backfill per DAG and closes it after the run completes.
    first = wait("published", lambda s: finished(s) and not s["open_backfills"])
    published = dict(report=digest(report), clean=digest(clean))
    content = json.loads(report.read_text())
    valid = next(corrupt.parent.glob("*.parquet")).read_bytes()
    corrupt.write_bytes(valid[: len(valid) // 2])

    logical_date = f"{args.day}T00:00:00+00:00"
    command = ["airflow", "backfill", "create", "--dag-id", DAG, "--max-active-runs", "1"]
    command += ["--from-date", logical_date, "--to-date", logical_date]
    subprocess.run([*base, *command, "--reprocess-behavior", "completed"], check=True)

    failing = wait("ingest_failed", lambda s: s["tasks"]["ingest"][0] == "up_for_retry")
    during = dict(report=digest(report), clean=digest(clean))
    corrupt.unlink()
    last = wait("recovered", finished)
    recovered = json.loads(report.read_text())
    downstream = [name for name in failing["tasks"] if name != "ingest"]
    checks = dict(
        last_good_files_preserved=during == published,
        downstream_blocked=all(failing["tasks"][t][0] != "success" for t in downstream),
        scheduler_retried=last["tasks"]["ingest"][1] > failing["tasks"]["ingest"][1],
        same_run_reused=set(first["runs"]) == set(last["runs"]),
        all_tasks_succeeded={s for s, _ in last["tasks"].values()} == {"success"},
        report_identical=digest(report) == published["report"],
        event_count_unchanged=recovered["integrity"] == content["integrity"],
        assignments_unchanged=all(
            recovered["experiments"][s][arm] == content["experiments"][s][arm]
            for s in content["experiments"]
            for arm in ("control_users", "treatment_users")
        ),
    )
    result = dict(
        source="synthetic",
        day=args.day,
        fault="truncated Parquet input",
        checks=checks,
        timeline=timeline,
        report_sha256=published["report"],
    )
    args.out.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(json.dumps(checks, indent=2))
    if not all(checks.values()):
        raise SystemExit("Recovery checks failed")


if __name__ == "__main__":
    main()
