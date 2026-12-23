"""Where everything lives."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from lakehouse.reconcile import Tables


def delta(path: Path) -> str:
    """DuckDB relation that reads a Delta table through its transaction log."""
    return f"delta_scan('{path.as_posix()}')"


@dataclass(frozen=True)
class Lake:
    root: Path
    archive: Path
    dbt_project: Path

    @classmethod
    def from_environment(cls) -> Lake:
        return cls(
            root=Path(os.environ.get("LAKEHOUSE_ROOT", "out/lake")),
            archive=Path(os.environ.get("LAKEHOUSE_ARCHIVE", ".source/online_retail_ii.zip")),
            dbt_project=Path(os.environ.get("LAKEHOUSE_DBT", "dbt")),
        )

    @property
    def landing(self) -> Path:
        return self.root / "landing"

    @property
    def bronze(self) -> Path:
        return self.root / "bronze" / "sales_lines"

    @property
    def silver(self) -> Path:
        return self.root / "silver" / "sales_lines"

    @property
    def quarantine(self) -> Path:
        return self.root / "silver" / "quarantine"

    @property
    def batch_log(self) -> Path:
        return self.root / "silver" / "batch_log"

    @property
    def gold(self) -> Path:
        return self.root / "gold" / "gold.duckdb"

    @property
    def results(self) -> Path:
        return self.root / "results"

    @property
    def tables(self) -> Tables:
        return Tables(*(delta(path) for path in (self.bronze, self.silver, self.quarantine, self.batch_log)))
