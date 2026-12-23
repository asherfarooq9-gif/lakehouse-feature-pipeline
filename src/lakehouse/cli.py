"""Command line entry point. Each Airflow task runs one of these commands."""

from __future__ import annotations

import argparse
import json
import logging
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import duckdb

from lakehouse.contract import ContractError, load_contract
from lakehouse.gold import GoldError, build
from lakehouse.lake import Lake, delta
from lakehouse.landing import LandingError, fetch, land_source, list_batches
from lakehouse.reconcile import ReconcileError, reconcile
from lakehouse.train import TrainingError, evaluate, load

EXPECTED_ERRORS = (ContractError, GoldError, LandingError, ReconcileError, TrainingError)

log = logging.getLogger("lakehouse")


def main(arguments: Sequence[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    options = _parser().parse_args(arguments)
    try:
        _run(options, Lake.from_environment())
    except EXPECTED_ERRORS as error:
        log.error("%s failed: %s", options.command, error)
        return 1
    return 0


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="lakehouse", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("fetch", help="download the UCI file (45 MB) and check its sha256")
    commands.add_parser("land", help="split the workbook into monthly batches")
    for name in ("bronze", "silver"):
        job = commands.add_parser(name, help=f"load batches into {name}")
        job.add_argument("--from", dest="first", default="", help="first month, YYYY-MM")
        job.add_argument("--to", dest="last", default="", help="last month, YYYY-MM")
        job.add_argument("--replay", action="store_true", help="also load batches that were loaded before")
    commands.add_parser("reconcile", help="account for every source row")
    commands.add_parser("gold", help="build and test the dbt models")
    commands.add_parser("train", help="train and evaluate the model")
    return parser


def _run(options: argparse.Namespace, lake: Lake) -> None:
    if options.command == "fetch":
        log.info("source file ready: %s", fetch(lake.archive.parent))
    elif options.command == "land":
        land_source(lake.archive, lake.landing)
    elif options.command in ("bronze", "silver"):
        _spark(options, lake)
    elif options.command == "reconcile":
        with duckdb.connect() as db:
            report = reconcile(db, load_contract(), list_batches(lake.landing), lake.tables)
        _save(lake.results / "reconciliation.json", report)
    elif options.command == "gold":
        build(lake.dbt_project, delta(lake.silver), lake.gold)
    else:
        _save(lake.results / "model.json", evaluate(load(lake.gold)))


def _spark(options: argparse.Namespace, lake: Lake) -> None:
    from lakehouse import spark_jobs  # starts slowly and needs Java, so only when used

    spark = spark_jobs.session()
    try:
        batches = spark_jobs.pending(spark, lake, options.first, options.last, options.replay)
        job = spark_jobs.load_bronze if options.command == "bronze" else spark_jobs.load_silver
        job(spark, lake, batches)
    finally:
        spark.stop()


def _save(path: Path, report: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    log.info("%s", json.dumps(report))
