"""Spark and Delta on small files. Needs Java and the Delta JARs, so it runs in GitHub Actions only."""

from __future__ import annotations

import importlib.util
import os
from pathlib import Path

import duckdb
import pytest

from conftest import GOOD
from lakehouse.contract import load_contract
from lakehouse.lake import Lake
from lakehouse.landing import LandingError, list_batches, write_batch
from lakehouse.reconcile import ReconcileError, fingerprint, reconcile
from test_contract import test_each_rule_gives_its_own_reason as rule_cases

pytestmark = pytest.mark.integration

HEADER = list(GOOD)
JANUARY, FEBRUARY = "2010-01-01 00:00:00", "2010-02-01 00:00:00"


@pytest.fixture(scope="module")
def spark():
    os.environ["PYSPARK_SUBMIT_ARGS"] = "--packages io.delta:delta-spark_4.3_2.13:4.5.0 pyspark-shell"
    from lakehouse.spark_jobs import session

    spark = session()
    yield spark
    spark.stop()


@pytest.fixture
def lake(tmp_path) -> Lake:
    return Lake(tmp_path, tmp_path / "none.zip", Path("dbt"))


def deliver(lake, batch_id, lines, known_at=JANUARY, header=HEADER):
    rows = [
        [{**GOOD, "source_row": str(n), **line}.get(c, "") for c in header] for n, line in enumerate(lines, 2)
    ]
    write_batch(lake.landing, batch_id, header, rows, known_at)


def load(spark, lake, **options):
    from lakehouse import spark_jobs

    choice = {"first": "", "last": "", "replay": False, **options}
    batches = spark_jobs.pending(spark, lake, **choice)
    spark_jobs.load_bronze(spark, lake, batches)
    spark_jobs.load_silver(spark, lake, batches)
    return [batch.batch_id for batch in batches]


def contents(lake):
    with duckdb.connect() as db:
        return {name: fingerprint(db, relation) for name, relation in vars(lake.tables).items()}


def check(lake):
    with duckdb.connect() as db:
        return reconcile(db, load_contract(), list_batches(lake.landing), lake.tables)


def test_spark_and_duckdb_judge_every_kind_of_bad_row_the_same(spark, lake):
    cases = [changes for changes, _ in rule_cases.pytestmark[0].args[1] if "_corrupt_record" not in changes]
    deliver(lake, "2009-12-s1", [{k: v or "" for k, v in case.items()} for case in cases] + [{}, {}])
    load(spark, lake)
    report = check(lake)  # compares every stored value between the two engines
    assert report["quarantined_rows"] == len(cases)
    assert report["silver_rows"] == 2


def test_loading_again_and_replaying_change_nothing(spark, lake):
    deliver(lake, "2009-12-s1", [{}, {"price": "free"}])
    deliver(lake, "2009-12-s2", [{}, {"stock_code": "B"}], FEBRUARY)
    assert load(spark, lake) == ["2009-12-s1", "2009-12-s2"]
    first = contents(lake)
    assert load(spark, lake) == []
    assert load(spark, lake, replay=True) == ["2009-12-s1", "2009-12-s2"]
    assert contents(lake) == first
    assert check(lake)["repeated_across_batches"] == 1


def test_the_order_of_a_backfill_does_not_matter(spark, tmp_path):
    results = []
    for name, order in [("forward", ["2009-12", "2010-01"]), ("backward", ["2010-01", "2009-12"])]:
        lake = Lake(tmp_path / name, tmp_path / "none.zip", Path("dbt"))
        deliver(lake, "2009-12-s1", [{}, {"stock_code": "B"}])
        channel = [{"sales_channel": "web"}, {"stock_code": "C", "sales_channel": "web"}]
        deliver(lake, "2010-01-s1", channel, FEBRUARY, [*HEADER, "sales_channel"])
        for month in order:
            load(spark, lake, first=month, last=month)
        check(lake)
        with duckdb.connect() as db:
            silver = lake.tables.silver
            results.append(
                db.execute(
                    f"SELECT stock_code, batch_id, known_at, sales_channel FROM {silver} ORDER BY 1"
                ).fetchall()
            )
    assert results[0] == results[1]
    assert [row[3] for row in results[0]] == [None, None, "web"]


def test_a_crash_between_two_writes_is_repaired_by_the_next_run(spark, lake, monkeypatch):
    from lakehouse import spark_jobs

    deliver(lake, "2009-12-s1", [{}, {"price": "free"}])

    def crash(*_: object) -> None:
        raise RuntimeError("the machine died")

    with monkeypatch.context() as patch, pytest.raises(RuntimeError, match="died"):
        patch.setattr(spark_jobs, "upsert_lines", crash)
        load(spark, lake)
    assert load(spark, lake) == ["2009-12-s1"]
    assert check(lake)["silver_rows"] == 1


def test_a_crash_after_the_merge_but_before_the_batch_log_adds_nothing_twice(spark, lake, monkeypatch):
    from lakehouse import spark_jobs

    deliver(lake, "2009-12-s1", [{}, {"price": "free"}])
    write = spark_jobs._replace_batches

    def crash_at_the_log(frame, path, column, batches):
        if path == str(lake.batch_log):
            raise RuntimeError("the machine died")
        write(frame, path, column, batches)

    with monkeypatch.context() as patch, pytest.raises(RuntimeError, match="died"):
        patch.setattr(spark_jobs, "_replace_batches", crash_at_the_log)
        load(spark, lake)
    with duckdb.connect() as db:
        silver = fingerprint(db, lake.tables.silver)
        assert silver["rows"] == 1  # the merge was already saved
        assert load(spark, lake) == ["2009-12-s1"]
        assert fingerprint(db, lake.tables.silver) == silver
    assert check(lake)["quarantined_rows"] == 1


def test_a_line_that_ends_too_early_is_quarantined_not_dropped(spark, lake):
    lines = [list(GOOD.values()), ["3", "489434", "85048"], [*GOOD.values(), "extra", "cells"]]
    write_batch(lake.landing, "2009-12-s1", HEADER, lines, JANUARY)
    load(spark, lake)
    assert check(lake)["quarantine_reasons"] == {"malformed_row": 2}


def test_quotes_commas_and_line_breaks_survive(spark, lake):
    text = 'BALL, "LARGE"\nBLUE'
    deliver(lake, "2009-12-s1", [{"description": text}])
    load(spark, lake)
    assert check(lake)["silver_rows"] == 1
    with duckdb.connect() as db:
        assert db.execute(f"SELECT description FROM {lake.tables.silver}").fetchall() == [(text,)]


def test_a_loaded_batch_cannot_change(spark, lake):
    deliver(lake, "2009-12-s1", [{}])
    load(spark, lake)
    (lake.landing / "2009-12-s1" / "manifest.json").unlink()
    deliver(lake, "2009-12-s1", [{"quantity": "13"}])
    with pytest.raises(LandingError, match="changed after it was loaded"):
        load(spark, lake)


def test_control_the_checks_notice_a_merge_that_only_appends(spark, lake, monkeypatch):
    from lakehouse import spark_jobs

    path = Path("tests/broken/merge/merge.py")
    spec = importlib.util.spec_from_file_location("broken_merge", path)
    broken = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(broken)
    monkeypatch.setattr(spark_jobs, "upsert_lines", broken.upsert_lines)
    deliver(lake, "2009-12-s1", [{}])
    load(spark, lake)
    first = contents(lake)
    load(spark, lake, replay=True)
    assert contents(lake)["silver"] != first["silver"]
    with pytest.raises(ReconcileError, match="1 rows should not be there"):
        check(lake)
