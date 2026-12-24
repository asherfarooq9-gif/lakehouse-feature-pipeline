"""End-to-end proof. Runs inside the scheduler container and starts real Airflow DAG runs.

    docker compose exec -T airflow-scheduler /opt/pipeline/bin/python /opt/proof/prove.py > proof.json

1. load everything           2. run again: nothing may change
3. deliver damaged, late, repeated and extended files: each must be handled as promised
4. replay old batches through every step: nothing may change
5. remove the future from the input: no feature may change (and with a broken guard, some must)

The report goes to stdout, progress to stderr. The exit code is 1 if any check fails.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

import duckdb

from faults import CHANNEL_SALES, LATE_SALES, Injection, inject, next_number
from lakehouse.gold import build
from lakehouse.lake import Lake, delta
from lakehouse.landing import list_batches
from lakehouse.reconcile import fingerprint
from leakage import broken_project, leaks

DAG = "lakehouse"
RUN_TIMEOUT_SECONDS = 900
POLL_SECONDS = 15  # each poll starts the Airflow CLI, which takes CPU time away from Spark
BEFORE_LATE_ARRIVAL = "cutoff < TIMESTAMP '2011-05-10 00:00:00'"
GOLD_TABLES = ("customer_features", "customer_labels", "training_set")


class ProofFailedError(RuntimeError):
    """The proof cannot continue."""


class Proof:
    def __init__(self, lake: Lake) -> None:
        self.lake = lake
        self.checks: list[dict[str, Any]] = []
        self.runs: list[dict[str, Any]] = []

    def check(self, name: str, passed: bool, **details: Any) -> None:
        print(f"{'ok  ' if passed else 'FAIL'} {name} {json.dumps(details)}", file=sys.stderr, flush=True)
        self.checks.append({"check": name, "passed": passed, **details})

    def run_dag(self, name: str, **conf: Any) -> None:
        run_id = f"proof-{name}-{int(time.time())}"
        started = time.monotonic()
        _airflow("dags", "trigger", DAG, "--run-id", run_id, "--conf", json.dumps(conf))
        while True:
            state = _run_state(run_id)
            seconds = round(time.monotonic() - started)
            if state in ("success", "failed"):
                break
            if seconds > RUN_TIMEOUT_SECONDS:
                raise ProofFailedError(f"DAG run {run_id} is still {state} after {seconds} seconds")
            time.sleep(POLL_SECONDS)
        tasks = _task_states(run_id)
        self.runs.append({"run": name, "conf": conf, "state": state, "seconds": seconds, "tasks": tasks})
        if state != "success":
            failed = [task for task, (task_state, _) in tasks.items() if task_state == "failed"]
            raise ProofFailedError(f"DAG run {name} failed in {', '.join(failed)}")

    def query(self, sql: str) -> list[tuple[Any, ...]]:
        with duckdb.connect() as db:
            if self.lake.gold.exists():
                db.execute(f"ATTACH '{self.lake.gold}' AS gold (READ_ONLY)")
            return db.execute(sql).fetchall()

    def snapshot(self) -> dict[str, Any]:
        """Row count and content hash of every table, plus the model report."""
        tables = self.lake.tables
        model = json.dumps(self.result("model")).encode()
        with duckdb.connect() as db:
            db.execute(f"ATTACH '{self.lake.gold}' AS gold (READ_ONLY)")
            result = {name: fingerprint(db, relation) for name, relation in vars(tables).items()}
            return {
                **result,
                **{name: fingerprint(db, f"gold.{name}") for name in GOLD_TABLES},
                "model_report": {"sha256": hashlib.sha256(model).hexdigest()},
            }

    def result(self, name: str) -> Any:
        return json.loads((self.lake.results / f"{name}.json").read_text(encoding="utf-8"))

    def doubled(self) -> int:
        rows = self.query(f"SELECT count(*) - count(DISTINCT row_id) FROM {delta(self.lake.silver)}")
        return int(rows[0][0])


def prove(proof: Proof, broken: Path | None, replay_from: str) -> dict[str, Any]:
    lake = proof.lake
    number = next_number(lake.landing)
    if number == 1:  # on a lake from an earlier proof everything is loaded already
        proof.run_dag("load")
    loaded = proof.snapshot()
    evidence = {
        "reconciliation": proof.result("reconciliation"),
        "model": proof.result("model"),
        "tables": loaded,
    }
    _check_totals(proof, evidence["reconciliation"])

    proof.run_dag("same-again")
    proof.check("running again changes no table", proof.snapshot() == loaded)

    early = _early_features(proof)
    silver_before = loaded["silver"]["rows"]
    injection = inject(lake.landing, number)
    proof.run_dag("faults")
    _check_faults(proof, injection, silver_before)
    proof.check(
        "late sales change no features at cutoffs before they arrived", _early_features(proof) == early
    )

    with_faults = proof.snapshot()
    proof.run_dag("replay", replay=True, first_month=replay_from)
    replayed = proof.snapshot()
    changed = [name for name, content in with_faults.items() if content != replayed[name]]
    proof.check("replaying loaded batches changes no table", not changed, changed=changed, first=replay_from)
    _check_leakage(proof, broken)
    return evidence


def _check_totals(proof: Proof, totals: dict[str, Any]) -> None:
    """Add up the numbers here as well, starting from the row counts in the landing manifests."""
    delivered = sum(batch.rows for batch in list_batches(proof.lake.landing))
    kept = totals["silver_rows"] + totals["quarantined_rows"] + totals["repeated_across_batches"]
    proof.check(
        "every delivered row is in silver, in quarantine, or a repeat of a row in silver",
        delivered == totals["source_rows"] == kept,
        delivered=delivered,
        accounted_for=kept,
    )


def _early_features(proof: Proof) -> list[tuple[Any, ...]]:
    return proof.query(
        "SELECT cutoff, count(*), sum(CAST(hash(feature) AS HUGEINT)) FROM gold.customer_features AS feature"
        f" WHERE {BEFORE_LATE_ARRIVAL} GROUP BY cutoff ORDER BY cutoff"
    )


def _check_faults(proof: Proof, injection: Injection, silver_before: int) -> None:
    lake = proof.lake
    found = dict(
        proof.query(
            f"SELECT source_row, reasons FROM {delta(lake.quarantine)}"
            f" WHERE batch_id = '{injection.corrupt_batch}'"
        )
    )
    proof.check(
        "each damaged row is quarantined with the expected reason",
        found == injection.expected_reasons,
        quarantined=len(found),
        reasons=sorted(set(found.values())),
    )
    added = proof.query(f"SELECT count(*) FROM {delta(lake.silver)}")[0][0] - silver_before
    expected = injection.good_rows_among_corrupt + LATE_SALES + CHANNEL_SALES
    proof.check(
        "only new valid sales were added; repeated deliveries added none",
        added == expected and proof.doubled() == 0,
        added=added,
        expected=expected,
    )
    customers = ", ".join(f"'{customer}'" for customer in injection.late_customers)
    seen = dict(
        proof.query(
            "SELECT strftime(cutoff, '%Y-%m-%d'), count(*) FROM gold.customer_features"
            f" WHERE customer_id IN ({customers}) GROUP BY 1 ORDER BY 1"
        )
    )
    proof.check(
        "February sales that arrived in May are used from the June cutoff, not in March",
        seen == {"2011-06-01": len(set(injection.late_customers))},
        late_customers_seen=seen,
    )
    web = proof.query(
        f"SELECT count(*) FROM {delta(lake.silver)} WHERE sales_channel = 'web'"
        f" AND batch_id = '{injection.channel_batch}'"
    )[0][0]
    proof.check("a new optional column reached silver", web == CHANNEL_SALES, rows=web)


def _check_leakage(proof: Proof, broken: Path | None) -> None:
    lake, silver = proof.lake, delta(proof.lake.silver)
    with tempfile.TemporaryDirectory() as folder:
        work = Path(folder)
        changed = leaks(lake.dbt_project, silver, lake.gold, work)
        compared = proof.query("SELECT count(*) FROM gold.customer_features")[0][0]
        proof.check("removing the future changes no feature", not changed, changed=changed, compared=compared)
        for guard in sorted(broken.glob("*_guard")) if broken else []:
            project = broken_project(lake.dbt_project, guard, work / guard.name)
            gold = work / f"{guard.name}.duckdb"
            build(project, silver, gold, command="run", select=["+customer_features"])
            changed = leaks(project, silver, gold, work, only=["2011-03-01"])
            proof.check(
                f"control: the same test fails with a broken {guard.name}", bool(changed), changed=changed
            )


def _airflow(*arguments: str) -> str:
    for attempt in range(1, 13):  # the DAG file may not have been read yet right after start-up
        result = subprocess.run(  # noqa: S603 - fixed program, no shell
            ["airflow", *arguments],  # noqa: S607
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        if result.returncode == 0:
            return result.stdout
        print(f"airflow {arguments[1]} attempt {attempt}: {result.stderr[-300:]}", file=sys.stderr)
        time.sleep(5)
    raise ProofFailedError(f"airflow {' '.join(arguments[:2])} keeps failing")


def _airflow_json(*arguments: str) -> list[dict[str, str]]:
    output = _airflow(*arguments, "--output", "json")
    rows: list[dict[str, str]] = json.loads(output[output.index("[{") :])
    return rows


def _run_state(run_id: str) -> str:
    runs = _airflow_json("dags", "list-runs", DAG)
    return next(run["state"] for run in runs if run["run_id"] == run_id)


def _task_states(run_id: str) -> dict[str, tuple[str, float]]:
    """State and seconds of the last attempt of each task, in the order they ran."""
    tasks = _airflow_json("tasks", "states-for-dag-run", DAG, run_id)
    result = {}
    for task in sorted(tasks, key=lambda task: task["start_date"] or "9"):
        seconds = 0.0
        if task["start_date"] and task["end_date"]:
            start, end = (dt.datetime.fromisoformat(task[key]) for key in ("start_date", "end_date"))
            seconds = round((end - start).total_seconds(), 1)
        result[task["task_id"]] = (task["state"], seconds)
    return result


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--broken-guards", type=Path, help="folder with broken guards for the control")
    parser.add_argument("--replay-from", default="", help="replay only batches from this month (YYYY-MM)")
    options = parser.parse_args()
    proof = Proof(Lake.from_environment())
    report: dict[str, Any] = {}
    try:
        report = prove(proof, options.broken_guards, options.replay_from)
    except ProofFailedError as error:
        proof.check(str(error), False)
    passed = all(check["passed"] for check in proof.checks)
    doubled = proof.doubled() if proof.lake.silver.exists() else None
    print(
        json.dumps(
            {
                "passed": passed,
                "sales_stored_twice": doubled,
                "checks": proof.checks,
                "runs": proof.runs,
                **report,
            },
            indent=2,
        )
    )
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
