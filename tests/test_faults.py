"""The injected faults must be what the proof says they are, otherwise the proof means nothing."""

from __future__ import annotations

import csv

import pytest

from conftest import GOOD, bronze
from faults import DAMAGE, REPEATED_BATCH, inject, next_number
from lakehouse.contract import SHA2_MACRO
from lakehouse.landing import list_batches, write_batch


@pytest.fixture
def landing(tmp_path):
    lines = [[*{**GOOD, "source_row": str(n)}.values()] for n in range(2, 700)]
    write_batch(tmp_path, REPEATED_BATCH, list(GOOD), lines, "2010-08-01 00:00:00")
    return tmp_path


def judged(db, contract, landing, batch_id):
    batch = next(b for b in list_batches(landing) if b.batch_id == batch_id)
    with batch.path.open(encoding="utf-8", newline="") as handle:
        rows = [
            {
                **{c: row.get(c) for c in contract.columns},
                "_corrupt_record": "cut off" if None in row.values() else None,
                "_batch_id": batch_id,
                "_known_at": batch.known_at,
            }
            for row in csv.DictReader(handle)
        ]
    db.execute(SHA2_MACRO)
    result = db.execute(f"SELECT source_row, reasons FROM ({contract.judged_sql(bronze(db, rows))})")
    return dict(result.fetchall())


def test_damaged_rows_are_rejected_for_the_expected_reason(db, contract, landing):
    injection = inject(landing, 1)
    found = judged(db, contract, landing, injection.corrupt_batch)
    assert {row: reason for row, reason in found.items() if reason} == injection.expected_reasons
    assert len(injection.expected_reasons) == len(DAMAGE) + 1
    assert sum(reason == "" for reason in found.values()) == injection.good_rows_among_corrupt


def test_the_other_deliveries_are_valid(db, contract, landing):
    injection = inject(landing, 1)
    for batch_id in (injection.late_batch, injection.channel_batch, injection.repeated_batch):
        assert set(judged(db, contract, landing, batch_id).values()) == {""}


def test_a_second_injection_uses_new_batches_and_new_customers(landing):
    first = inject(landing, next_number(landing))
    second = inject(landing, next_number(landing))
    assert (first.number, second.number) == (1, 2)
    assert not set(first.late_customers) & set(second.late_customers)
    assert len(list_batches(landing)) == 9
