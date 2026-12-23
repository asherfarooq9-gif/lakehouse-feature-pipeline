"""Synthetic faults for the end-to-end proof: damaged, late, repeated and extended deliveries.

Every injection gets a new number, so the proof can run again on a lake that already has older ones.
Synthetic invoices start with 9 and synthetic customers with 9; the real data uses neither.
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
from pathlib import Path

from lakehouse.contract import load_contract
from lakehouse.landing import list_batches, write_batch

REPEATED_BATCH = "2010-07-s1"
REPEATED_ROWS = 500
LATE_SALES = 40
CHANNEL_SALES = 20
LATE_ARRIVAL = "2011-05-10 00:00:00"

# field to change, bad value, reason that must be reported
DAMAGE = (
    ("invoice", "", "missing_invoice"),
    ("invoice", "12", "bad_invoice_number"),
    ("stock_code", "", "missing_stock_code"),
    ("stock_code", "TEST001", "test_row"),
    ("quantity", "a dozen", "bad_quantity"),
    ("quantity", "-3", "negative_quantity_without_cancellation"),
    ("invoice_date", "31/02/2011", "bad_invoice_date"),
    ("invoice_date", "2009-01-01 10:00:00", "invoice_date_before_dataset"),
    ("invoice_date", "2031-05-05 10:00:00", "invoice_date_after_arrival"),
    ("price", "GBP 5", "bad_price"),
    ("price", "-5.00", "negative_price"),
    ("customer_id", "unknown", "bad_customer_id"),
    ("country", "", "missing_country"),
)


@dataclass(frozen=True)
class Injection:
    number: int
    corrupt_batch: str
    expected_reasons: dict[str, str]  # source_row -> reason
    good_rows_among_corrupt: int
    late_batch: str
    late_customers: tuple[str, ...]
    repeated_batch: str
    channel_batch: str


def next_number(landing: Path) -> int:
    return 1 + sum(1 for batch in list_batches(landing) if "-corrupt-" in batch.batch_id)


def inject(landing: Path, number: int) -> Injection:
    if not 1 <= number <= 99:
        raise ValueError("the synthetic invoice numbers allow 99 injections; start with a new lake")
    header = list(load_contract().required)
    corrupt, reasons, good = _corrupt_rows(number, header)
    late = [
        _sale(number, 200 + n, f"2011-02-{1 + n % 28:02d} 11:00:00", customer=f"9{number:02d}{n:02d}")
        for n in range(LATE_SALES)
    ]
    channel = [
        {**_sale(number, 300 + n, "2011-06-03 12:00:00"), "sales_channel": "web"}
        for n in range(CHANNEL_SALES)
    ]
    injection = Injection(
        number=number,
        corrupt_batch=f"2011-05-corrupt-{number}",
        expected_reasons=reasons,
        good_rows_among_corrupt=good,
        late_batch=f"2011-05-late-{number}",
        late_customers=tuple(row["customer_id"] for row in late),
        repeated_batch=f"2011-06-repeated-{number}",
        channel_batch=f"2011-06-channel-{number}",
    )
    write_batch(landing, injection.corrupt_batch, header, corrupt, "2011-06-01 00:00:00")
    write_batch(landing, injection.late_batch, header, _lines(late), LATE_ARRIVAL)
    with (landing / REPEATED_BATCH / "sales.csv").open(encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle)
        next(reader)
        repeated = [row for row, _ in zip(reader, range(REPEATED_ROWS), strict=False)]
    write_batch(landing, injection.repeated_batch, header, repeated, "2011-06-15 00:00:00")
    write_batch(
        landing, injection.channel_batch, [*header, "sales_channel"], _lines(channel), "2011-07-01 00:00:00"
    )
    return injection


def _corrupt_rows(number: int, header: list[str]) -> tuple[list[list[str]], dict[str, str], int]:
    rows: list[list[str]] = []
    reasons: dict[str, str] = {}
    good = 0
    for n, (field, value, reason) in enumerate(DAMAGE):
        sale = _sale(number, 2 * n, "2011-05-05 10:00:00")
        rows.append(list({**sale, field: value}.values()))
        reasons[sale["source_row"]] = reason
        rows.append(list(_sale(number, 2 * n + 1, "2011-05-05 10:00:00").values()))
        good += 1
    cut_off = _sale(number, 100, "2011-05-05 10:00:00")
    rows.append(list(cut_off.values())[:4])  # the line ends in the middle
    reasons[cut_off["source_row"]] = "malformed_row"
    assert len(header) == len(cut_off)  # noqa: S101 - keeps the synthetic rows in step with the contract
    return rows, reasons, good


def _sale(number: int, n: int, when: str, customer: str = "") -> dict[str, str]:
    """A valid line, in the order of the contract's required columns."""
    return {
        "source_row": str(n + 2),
        "invoice": f"9{number:02d}{n:03d}",
        "stock_code": "85048",
        "description": "SYNTHETIC TEST LINE",
        "quantity": "2",
        "invoice_date": when,
        "price": "1.25",
        "customer_id": customer,
        "country": "United Kingdom",
    }


def _lines(rows: list[dict[str, str]]) -> list[list[str]]:
    return [list(row.values()) for row in rows]
