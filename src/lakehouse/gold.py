"""Build the gold tables with dbt on DuckDB, reading the silver Delta table."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

DBT_TIMEOUT_SECONDS = 600


class GoldError(RuntimeError):
    """dbt could not build the gold tables, or one of its data tests failed."""


def build(
    project: Path,
    silver: str,
    gold: Path,
    *,
    command: str = "build",
    select: Sequence[str] = (),
    variables: Mapping[str, Any] | None = None,
) -> None:
    """Run dbt. `silver` is the SQL relation to read, for example `delta_scan('/data/silver/sales_lines')`."""
    gold.parent.mkdir(parents=True, exist_ok=True)
    work = gold.with_suffix(".dbt")
    arguments = [
        sys.executable, "-c", "from dbt.cli.main import cli; cli()", command,
        "--project-dir", str(project), "--profiles-dir", str(project),
        "--target-path", str(work.resolve() / "target"), "--log-path", str(work.resolve() / "logs"),
        "--vars", json.dumps(dict(variables or {})), "--no-use-colors",
    ]  # fmt: skip
    if select:
        arguments += ["--select", *select]
    environment = {**os.environ, "SILVER_RELATION": silver, "GOLD_DB": str(gold.resolve())}
    result = subprocess.run(  # noqa: S603 - fixed program, no shell
        arguments,
        env=environment,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=DBT_TIMEOUT_SECONDS,
        check=False,
    )
    if result.returncode != 0:
        lines = (result.stdout + result.stderr).splitlines()
        important = [line for line in lines if any(word in line for word in ("FAIL", "ERROR", "Error"))]
        raise GoldError("dbt failed:\n" + "\n".join(important or lines[-20:]))
