from __future__ import annotations

import json

import pytest

from conftest import GOOD
from lakehouse import cli
from lakehouse.lake import Lake, delta
from lakehouse.landing import write_batch


@pytest.fixture
def lake(tmp_path, monkeypatch) -> Lake:
    monkeypatch.setenv("LAKEHOUSE_ROOT", str(tmp_path / "lake"))
    monkeypatch.setenv("LAKEHOUSE_ARCHIVE", str(tmp_path / "missing.zip"))
    return Lake.from_environment()


def test_a_missing_source_file_fails_with_a_clear_message(lake, caplog):
    assert cli.main(["land"]) == 1
    assert "run `lakehouse fetch` first" in caplog.text


def test_a_failed_check_makes_the_command_fail(lake, monkeypatch, caplog):
    write_batch(lake.landing, "2009-12-s1", list(GOOD), [], "2010-01-01 00:00:00")

    def broken(*_: object) -> None:
        raise cli.ReconcileError("silver: 1 expected row is missing")

    monkeypatch.setattr(cli, "reconcile", broken)
    assert cli.main(["reconcile"]) == 1
    assert "1 expected row is missing" in caplog.text
    assert not lake.results.exists()


def test_results_are_written_inside_the_lake(lake, monkeypatch):
    monkeypatch.setattr(cli, "reconcile", lambda *_: {"silver_rows": 3})
    assert cli.main(["reconcile"]) == 0
    assert json.loads((lake.results / "reconciliation.json").read_text()) == {"silver_rows": 3}


def test_gold_reads_silver_through_the_delta_log(lake, monkeypatch):
    seen = []
    monkeypatch.setattr(cli, "build", lambda *arguments: seen.append(arguments))
    assert cli.main(["gold"]) == 0
    assert seen == [(lake.dbt_project, delta(lake.silver), lake.gold)]


def test_a_bug_is_not_hidden_behind_a_short_message(lake, monkeypatch):
    monkeypatch.setattr(cli, "reconcile", lambda *_: 1 / 0)
    with pytest.raises(ZeroDivisionError):
        cli.main(["reconcile"])
