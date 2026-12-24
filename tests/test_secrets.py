from __future__ import annotations

import runpy

import pytest

NAMES = ["AIRFLOW_JWT_SECRET", "AIRFLOW_DB_PASSWORD", "POSTGRES_PASSWORD"]


def test_secrets_are_random_and_never_overwritten(tmp_path):
    create = runpy.run_path("deploy/create_secrets.py")["create"]
    first, second = tmp_path / "first", tmp_path / "second"
    create(first)
    create(second)
    values = [dict(line.split("=") for line in path.read_text().splitlines()) for path in (first, second)]
    assert [list(value) for value in values] == [NAMES, NAMES]
    everything = [secret for value in values for secret in value.values()]
    assert len(set(everything)) == 6
    assert min(map(len, everything)) == 64
    with pytest.raises(FileExistsError):
        create(first)
