"""
Integration test: data must flow all the way through the running platform.

    MinIO (ingestion) -> Airflow (processing) -> PostgreSQL (storage) -> Metabase (API check)

Needs the whole platform running (docker compose up) and Metabase set up
(python scripts/setup_metabase.py). Not part of the normal `pytest` run;
start it with:
    pytest -m integration -v
"""

import os
import subprocess
import time
import uuid
from pathlib import Path

import psycopg
import pytest
import requests
from dotenv import load_dotenv

from generate_sales import BUCKET, make_orders, minio_client, to_csv_bytes, upload
from setup_metabase import METABASE_URL, find_or_add_database, get_session

pytestmark = pytest.mark.integration  # every test in this file is an integration test

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DAG_ID = "sales_pipeline"
ROWS = 50


def airflow_cli(*args):
    """Run an Airflow command inside the airflow container."""
    # check=False: a failing command returns its exit code instead of raising,
    # because callers retry (the DAG may not be parsed yet right after startup)
    return subprocess.run(["docker", "compose", "exec", "-T", "airflow", "airflow", *args],
                          capture_output=True, text=True, cwd=PROJECT_ROOT, check=False)


def wait_until(check, timeout, message):
    """Call check() every 5 seconds until it returns True."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if check():
            return
        time.sleep(5)
    pytest.fail(f"Timed out after {timeout} seconds: {message}")


def warehouse_query(sql, *params):
    """Run a query in the warehouse (from this computer, through port 5433)."""
    with psycopg.connect(host="localhost", port=5433, dbname="warehouse",
                         user=os.environ["POSTGRES_USER"],
                         password=os.environ["POSTGRES_PASSWORD"]) as conn:
        return conn.execute(sql, params).fetchone()


@pytest.fixture(scope="module")
def test_file():
    """Upload a clean test file to MinIO and remember what it contains."""
    load_dotenv(PROJECT_ROOT / ".env")
    batch_id = uuid.uuid4().hex[:8]
    orders = make_orders(ROWS, days=30, batch_id=batch_id)
    name = f"sales_integration_{batch_id}.csv"
    upload(to_csv_bytes(orders), f"incoming/{name}")
    revenue = sum(order["quantity"] * float(order["unit_price"]) for order in orders)
    return {"name": name, "revenue": round(revenue, 2)}


@pytest.fixture(scope="module")
def loaded_file(test_file):
    """Switch the DAG on, trigger it, and wait until the file's rows are in Postgres."""
    # Right after startup Airflow may not have read the DAG file yet, so retry
    wait_until(lambda: airflow_cli("dags", "unpause", DAG_ID).returncode == 0,
               timeout=180, message=f"Airflow couldn't find the DAG '{DAG_ID}'")
    result = airflow_cli("dags", "trigger", DAG_ID)
    assert result.returncode == 0, result.stderr

    def rows_loaded():
        count = warehouse_query("SELECT count(*) FROM sales WHERE source_file = %s",
                                test_file["name"])[0]
        return count == ROWS

    wait_until(rows_loaded, timeout=300, message=f"{ROWS} rows from {test_file['name']}")
    return test_file


def test_postgres_has_every_row_and_the_right_revenue(loaded_file):
    count, revenue = warehouse_query(
        "SELECT count(*), sum(revenue) FROM sales WHERE source_file = %s", loaded_file["name"])
    assert count == ROWS
    assert float(revenue) == pytest.approx(loaded_file["revenue"])


def test_minio_file_moved_to_processed(loaded_file):
    # The file is archived right after the load, so give that a moment
    def archived():
        names = {obj.object_name for obj in minio_client().list_objects(BUCKET, recursive=True)}
        return (f"processed/{loaded_file['name']}" in names
                and f"incoming/{loaded_file['name']}" not in names)

    wait_until(archived, timeout=60, message="file moved from incoming/ to processed/")


def test_metabase_can_query_the_new_rows(loaded_file):
    session = get_session()
    database_id = find_or_add_database(session)
    response = requests.post(
        f"{METABASE_URL}/api/dataset",
        headers={"X-Metabase-Session": session},
        json={"database": database_id, "type": "native",
              "native": {"query": "SELECT count(*) FROM sales "
                                  f"WHERE source_file = '{loaded_file['name']}'"}},
        timeout=60,
    )
    response.raise_for_status()
    assert response.json()["data"]["rows"][0][0] == ROWS
