"""Write the random secrets that compose.yaml needs into `.env`. Refuses to replace an existing file.

uv run python deploy/create_secrets.py
"""

from __future__ import annotations

import os
import secrets
from pathlib import Path

NAMES = ("AIRFLOW_JWT_SECRET", "AIRFLOW_DB_PASSWORD", "POSTGRES_PASSWORD")


def create(path: Path) -> None:
    lines = "".join(f"{name}={secrets.token_hex(32)}\n" for name in NAMES)
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as file:
        file.write(lines)


if __name__ == "__main__":
    create(Path(__file__).parent.parent / ".env")
