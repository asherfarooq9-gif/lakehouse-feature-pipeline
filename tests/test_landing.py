from __future__ import annotations

import csv
import datetime as dt
import hashlib
import json
import zipfile

import pytest

from lakehouse.contract import ContractError, load_contract
from lakehouse.landing import (
    LandingError,
    cell_text,
    download,
    fetch,
    land_rows,
    land_source,
    list_batches,
    select,
    write_batch,
)

HEADER = list(load_contract().required)


def excel_row(day: int, month: int = 12, year: int = 2009, invoice: object = 489434.0) -> list[object]:
    when = dt.datetime(year, month, day, 7, 45)
    return [invoice, "85048", "BALL,\nLARGE", 12.0, when, 6.95, 13085.0, "United Kingdom"]


@pytest.mark.parametrize(
    ("value", "text"),
    [
        (13085.0, "13085"),
        (6.95, "6.95"),
        (0.00001, "0.00001"),
        (-1.5, "-1.5"),
        ("79323P", "79323P"),
        ("", ""),
        (None, ""),
        (dt.datetime(2009, 12, 1, 7, 45), "2009-12-01 07:45:00"),
        (dt.datetime(2009, 12, 1, 7, 45, 0, 600), "2009-12-01 07:45:00"),
    ],
)
def test_cells_become_plain_text(value, text):
    assert cell_text(value) == text


def test_rows_are_landed_as_one_batch_per_sheet_and_month(tmp_path):
    rows = [excel_row(1), excel_row(2), excel_row(5, month=1, year=2010)]
    land_rows(tmp_path, "s1", rows)
    batches = list_batches(tmp_path)
    assert [(b.batch_id, b.rows, b.known_at) for b in batches] == [
        ("2009-12-s1", 2, "2010-01-01 00:00:00"),
        ("2010-01-s1", 1, "2010-02-01 00:00:00"),
    ]
    with batches[0].path.open(encoding="utf-8", newline="") as handle:
        lines = list(csv.DictReader(handle))
    assert [line["source_row"] for line in lines] == ["2", "3"]
    assert lines[0]["description"] == "BALL,\nLARGE"


def test_landing_the_same_rows_again_changes_nothing(tmp_path):
    land_rows(tmp_path, "s1", [excel_row(1)])
    before = [b.sha256 for b in list_batches(tmp_path)]
    land_rows(tmp_path, "s1", [excel_row(1)])
    assert [b.sha256 for b in list_batches(tmp_path)] == before


def test_a_row_without_a_date_stops_the_extraction(tmp_path):
    with pytest.raises(LandingError, match="row 2"):
        land_rows(tmp_path, "s1", [[1.0, "a", "b", 1.0, "soon", 1.0, 1.0, "UK"]])


def test_a_delivered_batch_cannot_be_replaced_by_different_content(tmp_path):
    write_batch(tmp_path, "2009-12-s1", HEADER, [["1"] * 9], "2010-01-01 00:00:00")
    with pytest.raises(LandingError, match="different content"):
        write_batch(tmp_path, "2009-12-s1", HEADER, [["2"] * 9], "2010-01-01 00:00:00")


def test_a_file_that_does_not_match_its_manifest_is_refused(tmp_path):
    batch = write_batch(tmp_path, "2009-12-s1", HEADER, [["1"] * 9], "2010-01-01 00:00:00")
    batch.path.write_text("tampered", encoding="utf-8")
    with pytest.raises(LandingError, match="sha256"):
        batch.verified_header()


def test_a_verified_batch_returns_its_header(tmp_path):
    batch = write_batch(tmp_path, "2009-12-s1", HEADER, [["1"] * 9], "2010-01-01 00:00:00")
    assert batch.verified_header() == HEADER


def test_a_batch_without_a_required_column_is_refused(tmp_path):
    batch = write_batch(tmp_path, "2009-12-s1", HEADER[:-1], [["1"] * 8], "2010-01-01 00:00:00")
    with pytest.raises(ContractError, match="country"):
        batch.verified_header()


def test_an_unfinished_delivery_is_not_listed(tmp_path):
    (tmp_path / "2009-12-s1").mkdir()
    (tmp_path / "2009-12-s1" / "sales.csv").write_text("half a file", encoding="utf-8")
    assert list_batches(tmp_path) == []


@pytest.mark.parametrize("batch_id", ["../../etc", "2009-12", "2009-12-s1'; --"])
def test_batch_ids_that_could_escape_a_path_or_a_query_are_refused(tmp_path, batch_id):
    with pytest.raises(LandingError, match="batch id"):
        write_batch(tmp_path, batch_id, HEADER, [], "2010-01-01 00:00:00")


def test_a_manifest_with_a_bad_arrival_time_is_refused(tmp_path):
    batch = write_batch(tmp_path, "2009-12-s1", HEADER, [], "2010-01-01 00:00:00")
    manifest = batch.path.with_name("manifest.json")
    manifest.write_text(json.dumps({**json.loads(manifest.read_text()), "known_at": "soon"}))
    with pytest.raises(LandingError, match="manifest"):
        list_batches(tmp_path)


@pytest.fixture
def three(tmp_path):
    for month in (12, 1, 2):
        land_rows(tmp_path, "s1", [excel_row(1, month=month, year=2009 if month == 12 else 2010)])
    return list_batches(tmp_path)


def ids(batches):
    return [b.batch_id for b in batches]


def test_only_new_batches_are_selected(three):
    loaded = {three[0].batch_id: three[0].sha256}
    assert ids(select(three, loaded)) == ["2010-01-s1", "2010-02-s1"]


def test_a_backfill_replays_loaded_batches_in_the_range(three):
    loaded = {b.batch_id: b.sha256 for b in three}
    assert ids(select(three, loaded, "2010-01", "2010-01", replay=True)) == ["2010-01-s1"]
    assert select(three, loaded) == []


def test_a_loaded_batch_whose_content_changed_stops_the_run(three):
    with pytest.raises(LandingError, match="2009-12-s1"):
        select(three, {"2009-12-s1": "another hash"})


@pytest.mark.parametrize(("first", "last"), [("2010", ""), ("", "x"), ("2010-02", "2010-01")])
def test_a_bad_range_is_refused(three, first, last):
    with pytest.raises(LandingError, match="range"):
        select(three, {}, first, last)


def test_fetch_checks_the_hash_and_keeps_nothing_on_mismatch(tmp_path, monkeypatch):
    good = b"zip bytes"
    monkeypatch.setattr("lakehouse.landing.SOURCE_SHA256", hashlib.sha256(good).hexdigest())
    monkeypatch.setattr("lakehouse.landing.download", lambda: b"something else")
    with pytest.raises(LandingError, match="sha256"):
        fetch(tmp_path)
    assert list(tmp_path.iterdir()) == []
    monkeypatch.setattr("lakehouse.landing.download", lambda: good)
    assert fetch(tmp_path).read_bytes() == good


def test_fetch_does_not_download_twice(tmp_path, monkeypatch):
    good = b"zip bytes"
    monkeypatch.setattr("lakehouse.landing.SOURCE_SHA256", hashlib.sha256(good).hexdigest())
    monkeypatch.setattr("lakehouse.landing.download", lambda: good)
    fetch(tmp_path)
    monkeypatch.setattr("lakehouse.landing.download", lambda: pytest.fail("downloaded again"))
    fetch(tmp_path)


def test_a_download_is_retried_a_few_times_then_reported(monkeypatch):
    calls = []

    def unreachable(*_: object, **__: object) -> None:
        calls.append(1)
        raise OSError("no network")

    monkeypatch.setattr("urllib.request.urlopen", unreachable)
    with pytest.raises(LandingError, match="after 3 attempts"):
        download()
    assert len(calls) == 3


class FakeWorkbook:
    sheet_names = ("Year 2009-2010", "Year 2010-2011")

    def get_sheet_by_name(self, name: str) -> FakeWorkbook:
        self.day = 1 if name == self.sheet_names[0] else 2
        return self

    def iter_rows(self) -> list[list[object]]:
        return [["Invoice", "..."], excel_row(self.day)]


@pytest.fixture
def archive(tmp_path, monkeypatch):
    path = tmp_path / "source.zip"
    with zipfile.ZipFile(path, "w") as bundle:
        bundle.writestr("online_retail_II.xlsx", b"workbook")
    monkeypatch.setattr("lakehouse.landing.CalamineWorkbook.from_filelike", lambda _: FakeWorkbook())
    return path


def test_each_sheet_becomes_its_own_batches_without_the_header(archive, tmp_path):
    land_source(archive, tmp_path / "landing")
    batches = list_batches(tmp_path / "landing")
    assert [(b.batch_id, b.rows) for b in batches] == [("2009-12-s1", 1), ("2009-12-s2", 1)]


def test_a_workbook_that_was_landed_completely_is_not_read_again(archive, tmp_path, monkeypatch):
    land_source(archive, tmp_path / "landing")
    monkeypatch.setattr(
        "lakehouse.landing.CalamineWorkbook.from_filelike", lambda _: pytest.fail("read again")
    )
    land_source(archive, tmp_path / "landing")


def test_a_landing_that_stopped_halfway_is_finished_by_the_next_run(archive, tmp_path, monkeypatch):
    real = land_rows

    def stop_at_sheet_two(landing, source, rows):
        if source == "s2":
            raise OSError("disk full")
        real(landing, source, rows)

    with monkeypatch.context() as patch, pytest.raises(OSError, match="disk full"):
        patch.setattr("lakehouse.landing.land_rows", stop_at_sheet_two)
        land_source(archive, tmp_path / "landing")
    land_source(archive, tmp_path / "landing")
    assert len(list_batches(tmp_path / "landing")) == 2
