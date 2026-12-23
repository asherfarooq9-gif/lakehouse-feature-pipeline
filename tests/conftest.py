"""Shared helpers: a DuckDB stand-in for the bronze table."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import duckdb
import pytest

from lakehouse.contract import Contract, load_contract

GOOD = {
    "source_row": "2",
    "invoice": "489434",
    "stock_code": "85048",
    "description": "GLASS BALL",
    "quantity": "12",
    "invoice_date": "2009-12-01 07:45:00",
    "price": "6.95",
    "customer_id": "13085",
    "country": "United Kingdom",
}


@pytest.fixture(scope="session")
def contract() -> Contract:
    return load_contract()


@pytest.fixture
def db() -> Iterator[duckdb.DuckDBPyConnection]:
    with duckdb.connect() as connection:
        yield connection


def raw(**changes: str | None) -> dict[str, Any]:
    """One bronze row: a valid line with the given fields changed."""
    row = {
        **GOOD,
        "sales_channel": None,
        "_corrupt_record": None,
        "_batch_id": "2009-12-s1",
        "_known_at": "2010-01-01 00:00:00",
    }
    return {**row, **changes}


def bronze(db: duckdb.DuckDBPyConnection, rows: list[dict[str, Any]], name: str = "bronze") -> str:
    columns = list(rows[0])
    types = ", ".join(f"{c} {'TIMESTAMP' if c == '_known_at' else 'VARCHAR'}" for c in columns)
    db.execute(f"CREATE OR REPLACE TABLE {name} ({types})")
    marks = ", ".join("?" for _ in columns)
    db.executemany(f"INSERT INTO {name} VALUES ({marks})", [[r[c] for c in columns] for r in rows])
    return name
