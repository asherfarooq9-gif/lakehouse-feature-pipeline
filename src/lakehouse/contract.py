"""The data contract: which files are accepted, which rows are good, and what identifies a row.

The checks are generated as one SQL query that both Spark and DuckDB can run. Spark uses it to build the
silver table; DuckDB uses it to unit-test the rules and to recompute the result independently.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from importlib.resources import files

import yaml

# Spark has sha2() built in; this gives DuckDB the same function.
SHA2_MACRO = "CREATE OR REPLACE TEMP MACRO sha2(value, bits) AS sha256(value)"

SAFE_COLUMN = re.compile(r"^[a-z][a-z0-9_]{0,62}$")

# What makes two lines "the same sale". The source has no line number, so identical lines inside one
# batch are told apart by counting them.
IDENTITY = ("invoice", "stock_code", "invoice_ts", "quantity_int", "unit_price", "customer_id")

# What silver stores, selected from the query below. Spark writes these; reconcile compares all of them.
SILVER_COLUMNS = (
    "row_id", "invoice AS invoice_no", "is_cancellation", "stock_code", "description",
    "quantity_int AS quantity", "invoice_ts", "unit_price", "line_amount", "customer_id", "country",
    "known_at", "batch_id", "source_row",
)  # fmt: skip


class ContractError(ValueError):
    """A whole file breaks the contract, so none of it may be loaded."""


@dataclass(frozen=True)
class Rule:
    reason: str
    bad_when: str


@dataclass(frozen=True)
class Contract:
    version: int
    required: tuple[str, ...]
    optional: tuple[str, ...]
    rules: tuple[Rule, ...]

    @property
    def columns(self) -> tuple[str, ...]:
        return self.required + self.optional

    @property
    def quarantine_columns(self) -> tuple[str, ...]:
        """What quarantine stores: the text as delivered, with the reasons."""
        return ("batch_id", "source_row", "reasons", *self.required[1:], "corrupt_record")

    def check_header(self, header: Sequence[str]) -> tuple[str, ...]:
        """Refuse a header that breaks the contract. Returns new columns the contract does not know."""
        unsafe = [c for c in header if not SAFE_COLUMN.match(c)]
        if unsafe:
            raise ContractError(f"unsafe column names: {unsafe}")
        repeated = sorted({c for c in header if list(header).count(c) > 1})
        if repeated:
            raise ContractError(f"repeated columns: {', '.join(repeated)}")
        missing = [c for c in self.required if c not in header]
        if missing:
            raise ContractError(f"missing required columns: {', '.join(missing)}")
        return tuple(c for c in header if c not in self.columns)

    def judged_sql(self, relation: str, optional: Sequence[str] | None = None) -> str:
        """Every bronze row with typed values, the reasons to reject it, and an id if it is good.

        `optional` names the optional columns that exist in `relation` (default: all of them).
        """
        columns = self.required + tuple(self.optional if optional is None else optional)
        trimmed = ", ".join(f"nullif(trim({c}), '') AS {c}" for c in columns)
        malformed, *others = self.rules
        reasons = ", ".join(f"CASE WHEN {r.bad_when} THEN '{r.reason}' END" for r in others)
        identity = ", ".join(f"coalesce(CAST({c} AS STRING), '-')" for c in IDENTITY)
        # Names, rules and the relation come from this repository, never from the data.
        return f"""
WITH trimmed AS (
  SELECT _batch_id AS batch_id, _known_at AS known_at, _corrupt_record AS corrupt_record, {trimmed}
  FROM {relation}
), typed AS (
  SELECT *,
    CASE WHEN regexp_extract(quantity, '^-?[0-9]+$', 0) <> ''
         THEN try_cast(quantity AS INT) END AS quantity_int,
    CASE WHEN regexp_extract(invoice_date, '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}} [0-9:]{{8}}$', 0) <> ''
         THEN try_cast(invoice_date AS TIMESTAMP) END AS invoice_ts,
    CASE WHEN regexp_extract(price, '^-?[0-9]+([.][0-9]+)?$', 0) <> ''
         THEN try_cast(price AS DECIMAL(12,4)) END AS unit_price
  FROM trimmed
), judged AS (
  SELECT *,
    invoice LIKE 'C%' AS is_cancellation,
    CAST(quantity_int * unit_price AS DECIMAL(18,4)) AS line_amount,
    CASE WHEN {malformed.bad_when} THEN '{malformed.reason}' ELSE concat_ws(',', {reasons}) END AS reasons
  FROM typed
), numbered AS (
  SELECT *,
    row_number() OVER (
      PARTITION BY batch_id, reasons, {", ".join(IDENTITY)}
      ORDER BY try_cast(source_row AS INT)
    ) AS occurrence
  FROM judged
)
SELECT *,
  CASE WHEN reasons = '' THEN sha2(concat_ws('|', {identity}, CAST(occurrence AS STRING)), 256) END AS row_id
FROM numbered"""  # noqa: S608


def load_contract() -> Contract:
    raw = yaml.safe_load(files("lakehouse").joinpath("sales_lines.yml").read_text(encoding="utf-8"))
    columns = raw["columns"]
    return Contract(
        version=int(raw["version"]),
        required=tuple(c["name"] for c in columns if c["required"]),
        optional=tuple(c["name"] for c in columns if not c["required"]),
        rules=tuple(Rule(r["reason"], r["bad_when"]) for r in raw["rules"]),
    )
