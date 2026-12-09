"""
Cleaning and transformation rules for the sales files.

The rules come from notebooks/01_explore_sales.ipynb. They are plain pandas
functions with no Airflow code, so they can be unit tested without Docker
(tests/test_transform.py) and the DAG stays short.
"""

import io

import pandas as pd

EXPECTED_COLUMNS = ["order_id", "order_date", "customer_id", "product", "category",
                    "region", "quantity", "unit_price", "payment_method"]

# The correct spelling of every allowed value. Matching ignores case and extra
# spaces, so "  GAUTENG " becomes "Gauteng". (Title Case can't be used instead:
# it would turn "KwaZulu-Natal" into "Kwazulu-Natal" and "EFT" into "Eft".)
KNOWN_VALUES = {
    "category": ["Electronics", "Home & Kitchen", "Sports", "Books", "Clothing"],
    "region": ["Gauteng", "Western Cape", "KwaZulu-Natal", "Eastern Cape", "Free State"],
    "payment_method": ["Card", "EFT", "Cash on Delivery"],
}


def read_sales_csv(data):
    """
    Read the raw CSV bytes into a DataFrame, keeping every value as text.
    Raises ValueError if a column is missing, so a file in the wrong layout
    fails as a whole instead of being half-loaded.
    """
    df = pd.read_csv(io.BytesIO(data), dtype=str, keep_default_na=False)
    missing = [column for column in EXPECTED_COLUMNS if column not in df.columns]
    if missing:
        raise ValueError(f"missing columns: {', '.join(missing)}")
    return df[EXPECTED_COLUMNS]


def standardise_text(df):
    """Remove extra spaces everywhere, and fix the spelling of known values."""
    df = df.apply(lambda column: column.str.strip())
    for column, values in KNOWN_VALUES.items():
        correct_spelling = {value.lower(): value for value in values}
        # Values not in the list become NaN, and the row is rejected later.
        # Blanks stay blank, so they're reported as missing instead.
        df[column] = df[column].str.lower().map(correct_spelling).where(df[column] != "", "")
    return df


def clean_sales(raw):
    """
    Apply the cleaning rules to one file's rows.

    Returns three things:
      clean     - valid orders with proper types, plus a revenue column
      rejected  - rows that broke a rule, as they were in the file, with a 'reason'
      summary   - counts for the log: rows_read, duplicates_removed, rows_rejected, rows_clean
    """
    # 1. The same order exported twice: keep the first copy only.
    deduplicated = raw.drop_duplicates(subset="order_id", keep="first")
    df = standardise_text(deduplicated)

    # 2. Convert to real types. Anything that can't be converted becomes NaN/NaT.
    quantity = pd.to_numeric(df["quantity"], errors="coerce")
    unit_price = pd.to_numeric(df["unit_price"], errors="coerce")
    order_date = pd.to_datetime(df["order_date"], format="%Y-%m-%d", errors="coerce")

    # 3. Find the first rule each row breaks (one reason per row is enough).
    reason = pd.Series("", index=df.index)

    def flag(broken, text):
        reason[(reason == "") & broken] = text

    flag((df == "").any(axis=1), "missing value")
    for column in KNOWN_VALUES:
        flag(df[column].isna(), f"unknown {column}")
    flag(order_date.isna(), "invalid order_date")
    flag(quantity.isna() | (quantity <= 0) | (quantity % 1 != 0),
         "quantity must be a whole number above 0")
    flag(unit_price.isna() | (unit_price <= 0), "unit_price must be above 0")

    is_valid = reason == ""

    # 4. Build the clean table with proper types and the revenue column.
    clean = df[is_valid].copy()
    clean["order_date"] = order_date[is_valid].dt.date
    clean["quantity"] = quantity[is_valid].astype(int)
    clean["unit_price"] = unit_price[is_valid].round(2)
    clean["revenue"] = (clean["quantity"] * clean["unit_price"]).round(2)

    # Rejected rows keep their original values, so they can be checked and fixed.
    rejected = deduplicated[~is_valid].assign(reason=reason[~is_valid])

    summary = {
        "rows_read": len(raw),
        "duplicates_removed": len(raw) - len(deduplicated),
        "rows_rejected": len(rejected),
        "rows_clean": len(clean),
    }
    return clean.reset_index(drop=True), rejected.reset_index(drop=True), summary
