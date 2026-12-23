from __future__ import annotations

import duckdb
import pytest

from conftest import GOOD, bronze, raw
from lakehouse.contract import SHA2_MACRO, Contract, ContractError


def judge(db: duckdb.DuckDBPyConnection, contract: Contract, rows: list[dict[str, object]]) -> list[dict]:
    db.execute(SHA2_MACRO)
    result = db.execute(contract.judged_sql(bronze(db, rows)) + " ORDER BY batch_id, source_row")
    names = [d[0] for d in result.description]
    return [dict(zip(names, r, strict=True)) for r in result.fetchall()]


def reasons(db: duckdb.DuckDBPyConnection, contract: Contract, **changes: str | None) -> str:
    return judge(db, contract, [raw(**changes)])[0]["reasons"]


def test_a_valid_line_has_no_reasons_and_typed_values(db, contract):
    row = judge(db, contract, [raw()])[0]
    assert row["reasons"] == ""
    assert (row["quantity_int"], str(row["unit_price"]), str(row["line_amount"])) == (12, "6.9500", "83.4000")
    assert str(row["invoice_ts"]) == "2009-12-01 07:45:00"
    assert row["is_cancellation"] is False


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({"_corrupt_record": "2,489434"}, "malformed_row"),
        ({"source_row": "x"}, "bad_source_row"),
        ({"invoice": None}, "missing_invoice"),
        ({"invoice": "  "}, "missing_invoice"),
        ({"invoice": "A506401"}, "bad_invoice_number"),
        ({"stock_code": None}, "missing_stock_code"),
        ({"stock_code": "TEST001"}, "test_row"),
        ({"quantity": None}, "bad_quantity"),
        ({"quantity": "twelve"}, "bad_quantity"),
        ({"quantity": "12.5"}, "bad_quantity"),
        ({"quantity": "0"}, "bad_quantity"),
        ({"quantity": "99999999999"}, "bad_quantity"),
        ({"quantity": "-12"}, "negative_quantity_without_cancellation"),
        ({"invoice": "C489434"}, "positive_quantity_on_cancellation"),
        ({"invoice_date": None}, "bad_invoice_date"),
        ({"invoice_date": "2009"}, "bad_invoice_date"),
        ({"invoice_date": "2009-13-45 00:00:00"}, "bad_invoice_date"),
        ({"invoice_date": "1999-12-01 07:45:00"}, "invoice_date_before_dataset"),
        ({"invoice_date": "2010-01-01 00:00:01"}, "invoice_date_after_arrival"),
        ({"price": "free"}, "bad_price"),
        ({"price": "-1.00"}, "negative_price"),
        ({"customer_id": "13085.0"}, "bad_customer_id"),
        ({"country": None}, "missing_country"),
    ],
)
def test_each_rule_gives_its_own_reason(db, contract, changes, expected):
    assert reasons(db, contract, **changes) == expected


def test_every_rule_in_the_contract_is_covered_by_the_cases_above(contract):
    marks = test_each_rule_gives_its_own_reason.pytestmark[0].args[1]
    assert {rule.reason for rule in contract.rules} == {expected for _, expected in marks}


def test_all_reasons_are_reported_not_only_the_first(db, contract):
    assert reasons(db, contract, quantity="x", price="-1") == "bad_quantity,negative_price"


def test_a_malformed_row_gets_no_reasons_based_on_its_shifted_columns(db, contract):
    assert reasons(db, contract, _corrupt_record="2,489434", price=None, country=None) == "malformed_row"


def test_anonymous_sales_and_real_cancellations_are_valid(db, contract):
    assert reasons(db, contract, customer_id=None) == ""
    assert reasons(db, contract, invoice="C489434", quantity="-12") == ""


def test_rejected_lines_get_no_row_id(db, contract):
    assert judge(db, contract, [raw(price="free")])[0]["row_id"] is None


def test_the_same_line_in_two_batches_has_the_same_row_id(db, contract):
    rows = judge(db, contract, [raw(), raw(_batch_id="2010-12-s2", source_row="77", country="EIRE")])
    assert rows[0]["row_id"] == rows[1]["row_id"]


def test_a_repeated_line_inside_one_batch_is_kept_as_a_second_sale(db, contract):
    rows = judge(db, contract, [raw(), raw(source_row="3")])
    assert rows[0]["row_id"] != rows[1]["row_id"]


def test_a_missing_customer_does_not_shift_into_another_field(db, contract):
    rows = judge(db, contract, [raw(), raw(source_row="3", customer_id=None)])
    assert len({r["row_id"] for r in rows}) == 2


def test_header_accepts_new_columns_and_reports_them(contract):
    assert contract.check_header([*GOOD, "loyalty_tier"]) == ("loyalty_tier",)
    assert contract.check_header([*GOOD, "sales_channel"]) == ()


@pytest.mark.parametrize(
    ("header", "message"),
    [
        ([c for c in GOOD if c != "price"], "missing required columns: price"),
        ([*GOOD, "price"], "repeated columns: price"),
        ([*GOOD, "x; DROP TABLE"], "unsafe column names"),
        ([*GOOD, "_batch_id"], "unsafe column names"),
    ],
)
def test_header_that_breaks_the_contract_is_refused(contract, header, message):
    with pytest.raises(ContractError, match=message):
        contract.check_header(header)
