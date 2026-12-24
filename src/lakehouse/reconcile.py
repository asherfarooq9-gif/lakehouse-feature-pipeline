"""Account for every source row, using DuckDB to check what Spark wrote.

The rules are applied again to the bronze table by a second engine. The result must be exactly the rows in
silver and quarantine, value by value, so a row that was lost, doubled or changed after bronze is found.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import duckdb

from lakehouse.contract import SHA2_MACRO, SILVER_COLUMNS, Contract
from lakehouse.landing import Batch


class ReconcileError(RuntimeError):
    """The tables do not add up to the delivered files."""


@dataclass(frozen=True)
class Tables:
    """SQL relations: table names in tests, `delta_scan(...)` in the pipeline."""

    bronze: str
    silver: str
    quarantine: str
    batch_log: str


def reconcile(
    db: duckdb.DuckDBPyConnection, contract: Contract, batches: Sequence[Batch], tables: Tables
) -> dict[str, Any]:
    present = {row[0] for row in db.execute(f"DESCRIBE SELECT * FROM {tables.bronze}").fetchall()}
    optional = [column for column in contract.optional if column in present]
    db.execute(SHA2_MACRO)
    judged = contract.judged_sql(tables.bronze, optional)
    db.execute(f"CREATE OR REPLACE TEMP TABLE expected AS {judged}")
    silver = [*SILVER_COLUMNS, *optional]
    stored = ", ".join(column.split(" AS ")[-1] for column in silver)
    rejected = ", ".join(contract.quarantine_columns)
    problems = [
        *_batch_problems(db, batches, tables.batch_log),
        *_difference(
            db,
            "silver",
            # Of a sale that was delivered more than once, the merge keeps the earliest arrival.
            f"SELECT {', '.join(silver)} FROM expected WHERE row_id IS NOT NULL"
            " QUALIFY row_number() OVER (PARTITION BY row_id ORDER BY known_at, batch_id) = 1",
            f"SELECT {stored} FROM {tables.silver}",
        ),
        *_difference(
            db,
            "quarantine",
            f"SELECT {rejected} FROM expected WHERE reasons <> ''",
            f"SELECT {rejected} FROM {tables.quarantine}",
        ),
    ]
    if problems:
        raise ReconcileError("; ".join(problems))
    return _summary(db)


def _batch_problems(db: duckdb.DuckDBPyConnection, batches: Sequence[Batch], batch_log: str) -> list[str]:
    """Compare, for each batch: rows promised by the manifest, rows in bronze, and rows in the log."""
    in_bronze = _counts(
        db, "SELECT batch_id, count(*), count(row_id), count(*) - count(row_id) FROM expected GROUP BY 1"
    )
    in_log = _counts(db, f"SELECT batch_id, source_rows, clean_rows, quarantined_rows FROM {batch_log}")
    delivered = {batch.batch_id: batch.rows for batch in batches}
    problems = []
    for batch_id in sorted(in_bronze.keys() | in_log.keys()):
        promised, bronze, logged = delivered.get(batch_id), in_bronze.get(batch_id), in_log.get(batch_id)
        if bronze is None or bronze != logged or bronze[0] != promised:
            problems.append(f"{batch_id}: manifest {promised}, bronze {bronze}, log {logged}")
    return problems


def _counts(db: duckdb.DuckDBPyConnection, sql: str) -> dict[str, tuple[int, ...]]:
    return {row[0]: tuple(row[1:]) for row in db.execute(sql).fetchall()}


def _difference(db: duckdb.DuckDBPyConnection, name: str, expected: str, actual: str) -> list[str]:
    missing = _one(db, f"SELECT count(*) FROM ({expected} EXCEPT ALL {actual})")
    extra = _one(db, f"SELECT count(*) FROM ({actual} EXCEPT ALL {expected})")
    if missing == extra == 0:
        return []
    return [f"{name}: {missing} expected rows are missing and {extra} rows should not be there"]


def _summary(db: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    reasons = db.execute(
        "SELECT reasons, count(*) FROM expected WHERE reasons <> '' GROUP BY 1 ORDER BY 2 DESC, 1"
    ).fetchall()
    silver = _one(db, "SELECT count(DISTINCT row_id) FROM expected")
    return {
        "batches": _one(db, "SELECT count(DISTINCT batch_id) FROM expected"),
        "source_rows": _one(db, "SELECT count(*) FROM expected"),
        "silver_rows": silver,
        "quarantined_rows": sum(count for _, count in reasons),
        "repeated_across_batches": _one(db, "SELECT count(row_id) FROM expected") - silver,
        "quarantine_reasons": dict(reasons),
    }


def fingerprint(db: duckdb.DuckDBPyConnection, relation: str) -> dict[str, Any]:
    """Row count plus a hash of all values that does not depend on row order."""
    row = db.execute(
        f"SELECT count(*), coalesce(sum(CAST(hash(content) AS HUGEINT)), 0) FROM {relation} AS content"
    ).fetchone()
    assert row is not None  # noqa: S101 - an aggregate always returns one row
    return {"rows": row[0], "hash": f"{row[1]:x}"}


def _one(db: duckdb.DuckDBPyConnection, sql: str) -> int:
    row = db.execute(sql).fetchone()
    assert row is not None  # noqa: S101 - an aggregate always returns one row
    return int(row[0])
