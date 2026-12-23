"""Black-box leakage test: delete everything a cutoff could not know, rebuild, and compare the features.

This does not trust the macro under test. It removes the future from the input with its own filter, so a
feature that changes must have used something from after the cutoff.
"""

from __future__ import annotations

import shutil
from collections.abc import Sequence
from pathlib import Path

import duckdb

from lakehouse.gold import build


def broken_project(project: Path, broken_macros: Path, target: Path) -> Path:
    """A copy of the dbt project with some macros replaced by deliberately broken ones."""
    shutil.copytree(project, target)
    for macro in broken_macros.glob("*.sql"):
        original = target / "macros" / macro.name
        if not original.exists():
            raise FileNotFoundError(f"{macro.name} does not replace anything")
        shutil.copyfile(macro, original)
    return target


def leaks(project: Path, silver: str, gold: Path, work: Path, only: Sequence[str] = ()) -> dict[str, int]:
    """How many feature rows change, per cutoff, when the future is removed. Empty means no leakage."""
    with duckdb.connect(str(gold), read_only=True) as db:
        cutoffs = db.execute("SELECT strftime(cutoff, '%Y-%m-%d'), split FROM cutoffs ORDER BY 1").fetchall()
    changed: dict[str, int] = {}
    for cutoff, split in cutoffs:
        if only and cutoff not in only:
            continue
        moment = f"timestamp '{cutoff} 00:00:00'"
        past = f"(select * from {silver} where invoice_ts < {moment} and known_at <= {moment})"
        rebuilt = work / f"past-{cutoff}.duckdb"
        build(
            project,
            past,
            rebuilt,
            command="run",
            select=["+customer_features"],
            variables={"cutoffs": [{"cutoff": cutoff, "split": split}]},
        )
        count = _different_rows(gold, rebuilt, cutoff)
        if count:
            changed[cutoff] = count
    return changed


def _different_rows(gold: Path, rebuilt: Path, cutoff: str) -> int:
    with duckdb.connect() as db:
        db.execute(f"ATTACH '{gold.as_posix()}' AS everything (READ_ONLY)")
        db.execute(f"ATTACH '{rebuilt.as_posix()}' AS past (READ_ONLY)")
        full = f"SELECT * FROM everything.customer_features WHERE cutoff = TIMESTAMP '{cutoff}'"
        row = db.execute(
            f"SELECT (SELECT count(*) FROM ({full} EXCEPT ALL SELECT * FROM past.customer_features))"
            f" + (SELECT count(*) FROM (SELECT * FROM past.customer_features EXCEPT ALL {full}))"
        ).fetchone()
    assert row is not None  # noqa: S101 - an aggregate always returns one row
    return int(row[0])
