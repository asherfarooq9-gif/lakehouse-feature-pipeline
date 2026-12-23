from __future__ import annotations

from pathlib import Path

import pytest

from conftest import bronze, raw
from lakehouse.contract import SHA2_MACRO
from lakehouse.landing import Batch
from lakehouse.reconcile import ReconcileError, Tables, fingerprint, reconcile

TABLES = Tables("bronze", "silver", "quarantine", "batch_log")


def batch(batch_id: str, rows: int) -> Batch:
    return Batch(batch_id, Path("unused"), rows, "sha", "2010-01-01 00:00:00")


BATCHES = [batch("2009-12-s1", 3), batch("2009-12-s2", 2)]


@pytest.fixture
def lake(db, contract):
    """Two batches: s2 repeats one line of s1, and s1 has one bad line."""
    db.execute(SHA2_MACRO)
    rows = [
        raw(source_row="2"),
        raw(source_row="3", stock_code="B"),
        raw(source_row="4", price="free"),
        raw(source_row="2", _batch_id="2009-12-s2"),
        raw(source_row="3", _batch_id="2009-12-s2", stock_code="C"),
    ]
    judged = contract.judged_sql(bronze(db, rows))
    db.execute(f"CREATE TABLE judged AS {judged}")
    db.execute(
        "CREATE TABLE silver AS SELECT * FROM judged WHERE row_id IS NOT NULL"
        " QUALIFY row_number() OVER (PARTITION BY row_id ORDER BY known_at, batch_id) = 1"
    )
    db.execute(
        "CREATE TABLE quarantine AS SELECT batch_id, source_row, reasons FROM judged WHERE reasons <> ''"
    )
    db.execute(
        "CREATE TABLE batch_log AS SELECT batch_id, 'sha' AS sha256, count(*) AS source_rows,"
        " count(row_id) AS clean_rows, count(*) - count(row_id) AS quarantined_rows FROM judged GROUP BY 1"
    )
    return db


def test_every_source_row_is_accounted_for(lake, contract):
    report = reconcile(lake, contract, BATCHES, TABLES)
    assert report == {
        "batches": 2,
        "source_rows": 5,
        "silver_rows": 3,
        "quarantined_rows": 1,
        "repeated_across_batches": 1,
        "quarantine_reasons": {"bad_price": 1},
    }


@pytest.mark.parametrize(
    ("damage", "message"),
    [
        ("INSERT INTO silver SELECT * FROM silver LIMIT 1", "silver"),
        ("DELETE FROM silver WHERE stock_code = 'B'", "silver"),
        ("UPDATE silver SET known_at = known_at + INTERVAL 1 DAY", "silver"),
        ("DELETE FROM quarantine", "quarantine"),
        ("UPDATE quarantine SET reasons = 'other'", "quarantine"),
        ("DELETE FROM bronze WHERE source_row = '3'", "2009-12-s1"),
        ("UPDATE batch_log SET clean_rows = 7", "2009-12-s1"),
        ("DELETE FROM batch_log WHERE batch_id = '2009-12-s2'", "2009-12-s2"),
    ],
)
def test_any_lost_doubled_or_changed_row_is_reported(lake, contract, damage, message):
    lake.execute(damage)
    with pytest.raises(ReconcileError, match=message):
        reconcile(lake, contract, BATCHES, TABLES)


def test_a_loaded_batch_that_was_never_delivered_is_reported(lake, contract):
    with pytest.raises(ReconcileError, match="2009-12-s2"):
        reconcile(lake, contract, BATCHES[:1], TABLES)


def test_fingerprint_ignores_row_order_but_not_content_or_repeats(db):
    db.execute("CREATE TABLE a AS SELECT * FROM (VALUES (1, 'x'), (2, 'y')) t(n, s)")
    db.execute("CREATE TABLE b AS SELECT * FROM a ORDER BY n DESC")
    db.execute("CREATE TABLE doubled AS SELECT * FROM a UNION ALL SELECT * FROM a")
    db.execute("CREATE TABLE changed AS SELECT n, 'x' AS s FROM a")
    first = fingerprint(db, "a")
    assert first["rows"] == 2
    assert fingerprint(db, "b") == first
    assert fingerprint(db, "doubled") != first
    assert fingerprint(db, "changed") != first
