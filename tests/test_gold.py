from __future__ import annotations

import datetime as dt
from pathlib import Path

import duckdb
import pytest

from lakehouse.gold import GoldError, build
from leakage import broken_project, leaks

DBT = Path("dbt")
BROKEN = Path("tests/broken")


def line(customer, invoice, day, *, known=None, product="A", amount="10", cancelled=False):
    """known defaults to the first of the next month, like the real monthly files."""
    when = dt.datetime.fromisoformat(day)
    known_at = dt.datetime.fromisoformat(known) if known else (when.replace(day=1) + dt.timedelta(32))
    known_at = known_at if known else known_at.replace(day=1, hour=0, minute=0)
    return (f"{invoice}-{product}", customer, invoice, product, cancelled, when, known_at, amount)


LINES = [
    line("10001", "500001", "2011-02-20 10:00", product="A", amount="30"),
    line("10001", "500001", "2011-02-20 10:00", product="B", amount="20"),
    line("10001", "500002", "2011-01-10 09:00", product="A", amount="5.5"),
    line("10001", "C500003", "2011-02-25 09:00", product="A", amount="-30", cancelled=True),
    line("10001", "500004", "2010-08-01 09:00", product="Z", amount="999"),  # before the window
    line("10001", "500005", "2011-03-01 00:00", product="C", amount="7"),  # exactly at the cutoff
    # Sold in February, but the shop reported it only on 10 May.
    line("10002", "500006", "2011-02-10 09:00", known="2011-05-10 00:00", amount="44"),
    line("10003", "500007", "2011-02-11 09:00"),  # never comes back
    line("10004", "C500008", "2011-02-12 09:00", cancelled=True, amount="-1"),  # only a cancellation
    line(None, "500009", "2011-02-12 09:00"),  # anonymous
    line("10005", "500010", "2011-12-09 12:00"),  # completes the last label period
]


@pytest.fixture(scope="module")
def silver(tmp_path_factory) -> str:
    path = tmp_path_factory.mktemp("silver") / "lines.parquet"
    with duckdb.connect() as db:
        db.execute(
            "CREATE TABLE lines (row_id VARCHAR, customer_id VARCHAR, invoice_no VARCHAR, stock_code VARCHAR,"
            " is_cancellation BOOLEAN, invoice_ts TIMESTAMP, known_at TIMESTAMP, line_amount DECIMAL(18,4))"
        )
        db.executemany("INSERT INTO lines VALUES (?, ?, ?, ?, ?, ?, ?, ?)", LINES)
        db.execute(f"COPY lines TO '{path.as_posix()}'")
    return f"read_parquet('{path.as_posix()}')"


@pytest.fixture(scope="module")
def gold(silver, tmp_path_factory) -> Path:
    path = tmp_path_factory.mktemp("gold") / "gold.duckdb"
    build(DBT, silver, path)
    return path


def features(gold: Path, customer: str, cutoff: str) -> dict | None:
    with duckdb.connect(str(gold), read_only=True) as db:
        result = db.execute(
            "SELECT * FROM training_set WHERE customer_id = ? AND cutoff = ?::TIMESTAMP", [customer, cutoff]
        )
        row = result.fetchone()
        return dict(zip([d[0] for d in result.description], row, strict=True)) if row else None


def test_features_match_a_hand_worked_example(gold):
    row = features(gold, "10001", "2011-03-01")
    assert row["recency_days"] == 9
    assert row["days_since_first_order_180d"] == 50
    assert (row["orders_30d"], row["orders_90d"], row["orders_180d"]) == (1, 2, 2)
    assert (row["products_180d"], row["cancellations_180d"]) == (2, 1)
    assert str(row["net_revenue_180d"]) == "25.5000"


def test_a_sale_exactly_at_the_cutoff_is_the_future(gold):
    assert features(gold, "10001", "2011-03-01")["bought_again"] == 1
    assert features(gold, "10003", "2011-03-01")["bought_again"] == 0


def test_a_late_line_is_hidden_until_it_arrived(gold):
    assert features(gold, "10002", "2011-03-01") is None
    assert features(gold, "10002", "2011-06-01")["orders_180d"] == 1


def test_customers_without_a_purchase_in_the_window_are_left_out(gold):
    assert features(gold, "10004", "2011-03-01") is None


def test_features_do_not_change_when_the_future_is_removed(silver, gold, tmp_path):
    assert leaks(DBT, silver, gold, tmp_path) == {}


# Rows that differ: 10001 before and after the change, and the customers a broken guard lets in.
@pytest.mark.parametrize(("name", "changed"), [("event_guard", 3), ("arrival_guard", 1)])
def test_the_leakage_checks_catch_a_broken_guard(silver, tmp_path, name, changed):
    project = broken_project(DBT, BROKEN / name, tmp_path / "project")
    broken = tmp_path / "broken.duckdb"
    with pytest.raises(GoldError, match="features_never_use_the_future"):
        build(project, silver, broken)
    build(project, silver, broken, command="run")  # the same tables without the test that refuses them
    assert leaks(project, silver, broken, tmp_path, only=["2011-03-01"]) == {"2011-03-01": changed}


def test_a_failed_build_leaves_the_previous_gold_unchanged(silver, tmp_path):
    gold = tmp_path / "gold.duckdb"
    build(DBT, silver, gold)
    before = gold.read_bytes()
    early = f"(select * from {silver} where invoice_ts < timestamp '2011-11-01')"
    with pytest.raises(GoldError):
        build(DBT, early, gold)
    assert gold.read_bytes() == before
    build(DBT, silver, gold)  # what the failed build left behind does not get in the way
    with duckdb.connect() as db:
        db.execute(f"ATTACH '{gold.as_posix()}' AS gold (READ_ONLY)")
        assert db.execute("SELECT count(*) FROM gold.training_set").fetchone()[0] > 0


def test_an_unfinished_label_period_stops_the_build(silver, tmp_path):
    early = f"(select * from {silver} where invoice_ts < timestamp '2011-11-01')"
    with pytest.raises(GoldError, match="label_periods_are_complete"):
        build(DBT, early, tmp_path / "gold.duckdb")
