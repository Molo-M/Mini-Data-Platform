"""Unit tests for dags/transform.py. Run with: pytest"""

import csv
import io

import pandas as pd
import pytest

from transform import EXPECTED_COLUMNS, clean_sales, read_sales_csv, standardise_text

GOOD_ORDER = {
    "order_id": "ORD-test-0001",
    "order_date": "2026-12-01",
    "customer_id": "CUST-0001",
    "product": "Kettle",
    "category": "Home & Kitchen",
    "region": "KwaZulu-Natal",
    "quantity": "3",
    "unit_price": "399.00",
    "payment_method": "EFT",
}


def make_csv(*orders, columns=EXPECTED_COLUMNS):
    """Build CSV bytes from order dictionaries, like a file from MinIO."""
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=columns, extrasaction="ignore")
    writer.writeheader()
    writer.writerows(orders)
    return buffer.getvalue().encode("utf-8")


def order(**changes):
    """GOOD_ORDER with some values changed."""
    return {**GOOD_ORDER, **changes}


def run(*orders):
    return clean_sales(read_sales_csv(make_csv(*orders)))


# --- read_sales_csv ---------------------------------------------------------

def test_read_keeps_values_as_text():
    df = read_sales_csv(make_csv(order(quantity="03")))
    assert df.loc[0, "quantity"] == "03"


def test_read_rejects_file_with_missing_column():
    columns = [c for c in EXPECTED_COLUMNS if c != "region"]
    with pytest.raises(ValueError, match="region"):
        read_sales_csv(make_csv(GOOD_ORDER, columns=columns))


def test_read_drops_unexpected_columns():
    df = read_sales_csv(make_csv(order(notes="hi"), columns=EXPECTED_COLUMNS + ["notes"]))
    assert list(df.columns) == EXPECTED_COLUMNS


# --- standardise_text -------------------------------------------------------

@pytest.mark.parametrize("column, value, expected", [
    ("region", "  GAUTENG ", "Gauteng"),
    ("region", "kwazulu-natal", "KwaZulu-Natal"),
    ("payment_method", "eft", "EFT"),
    ("payment_method", "CASH ON DELIVERY", "Cash on Delivery"),
    ("category", " home & kitchen", "Home & Kitchen"),
    ("product", "  Kettle  ", "Kettle"),          # other columns: spaces removed only
])
def test_standardise_fixes_spelling(column, value, expected):
    df = standardise_text(read_sales_csv(make_csv(order(**{column: value}))))
    assert df.loc[0, column] == expected


def test_standardise_marks_unknown_value():
    df = standardise_text(read_sales_csv(make_csv(order(region="Limpopo"))))
    assert pd.isna(df.loc[0, "region"])


def test_standardise_keeps_blank_as_blank():
    df = standardise_text(read_sales_csv(make_csv(order(region="   "))))
    assert df.loc[0, "region"] == ""


# --- clean_sales ------------------------------------------------------------

def test_good_order_is_kept_with_types_and_revenue():
    clean, rejected, _ = run(GOOD_ORDER)
    assert rejected.empty
    row = clean.iloc[0]
    assert str(row["order_date"]) == "2026-12-01"
    assert row["quantity"] == 3
    assert row["unit_price"] == 399.00
    assert row["revenue"] == 1197.00


def test_duplicate_order_is_removed_not_rejected():
    clean, rejected, summary = run(GOOD_ORDER, GOOD_ORDER)
    assert len(clean) == 1
    assert rejected.empty
    assert summary["duplicates_removed"] == 1


@pytest.mark.parametrize("changes, reason", [
    ({"customer_id": ""}, "missing value"),
    ({"unit_price": "  "}, "missing value"),
    ({"region": "Limpopo"}, "unknown region"),
    ({"category": "Toys"}, "unknown category"),
    ({"payment_method": "Bitcoin"}, "unknown payment_method"),
    ({"order_date": "2026-02-30"}, "invalid order_date"),
    ({"order_date": "01/12/2026"}, "invalid order_date"),
    ({"quantity": "0"}, "quantity must be a whole number above 0"),
    ({"quantity": "-2"}, "quantity must be a whole number above 0"),
    ({"quantity": "1.5"}, "quantity must be a whole number above 0"),
    ({"quantity": "two"}, "quantity must be a whole number above 0"),
    ({"unit_price": "0"}, "unit_price must be above 0"),
    ({"unit_price": "R399"}, "unit_price must be above 0"),
])
def test_bad_rows_are_rejected_with_reason(changes, reason):
    clean, rejected, _ = run(order(**changes))
    assert clean.empty
    assert rejected.loc[0, "reason"] == reason


def test_rejected_rows_keep_original_values():
    _, rejected, _ = run(order(region="  limpopo ", quantity="0"))
    assert rejected.loc[0, "region"] == "  limpopo "
    assert rejected.loc[0, "quantity"] == "0"


def test_summary_counts_add_up():
    clean, rejected, summary = run(
        GOOD_ORDER, GOOD_ORDER,                                # 1 duplicate
        order(order_id="ORD-test-0002", quantity="0"),         # rejected
        order(order_id="ORD-test-0003", region=" gauteng "),   # fixed and kept
    )
    assert summary == {"rows_read": 4, "duplicates_removed": 1,
                       "rows_rejected": 1, "rows_clean": 2}
    assert len(clean) == 2 and len(rejected) == 1


def test_file_with_no_rows():
    clean, rejected, summary = clean_sales(read_sales_csv(make_csv()))
    assert clean.empty and rejected.empty
    assert summary["rows_clean"] == 0
