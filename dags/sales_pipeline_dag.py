"""
Sales pipeline: MinIO -> clean and transform -> PostgreSQL.

    wait_for_files >> transform_files >> load_to_warehouse >> archive_files

The bucket works like an inbox, with one "folder" (key prefix) per stage:

    incoming/    new files from the data generator, waiting to be processed
    staging/     cleaned data, waiting to be loaded (removed after loading)
    rejected/    rows that broke a cleaning rule, with the reason
    processed/   original files that were loaded successfully
    failed/      files that couldn't be read at all

A file only leaves incoming/ after its data is safely in Postgres, so a run
that fails part-way simply picks the same files up again next time.
"""

import io
import logging
from datetime import datetime, timedelta, timezone

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException

log = logging.getLogger(__name__)

BUCKET = "sales-data"
MINIO_CONN_ID = "minio_s3"       # set in docker-compose.yml (AIRFLOW_CONN_MINIO_S3)
WAREHOUSE_CONN_ID = "warehouse"  # set in docker-compose.yml (AIRFLOW_CONN_WAREHOUSE)

TABLE_COLUMNS = ["order_id", "order_date", "customer_id", "product", "category", "region",
                 "quantity", "unit_price", "revenue", "payment_method", "source_file"]

# ON CONFLICT DO NOTHING: an order that's already in the table is skipped,
# so loading the same file twice can never double-count sales.
INSERT_SQL = f"""
    INSERT INTO sales ({", ".join(TABLE_COLUMNS)})
    VALUES ({", ".join(["%s"] * len(TABLE_COLUMNS))})
    ON CONFLICT (order_id) DO NOTHING
"""


def read_object(s3, key):
    """Download an object from the bucket and return its bytes."""
    return s3.get_key(key, BUCKET).get()["Body"].read()


def move_object(s3, source_key, target_key):
    """Object storage has no real folders, so "moving" means copy, then delete."""
    s3.copy_object(source_bucket_key=source_key, dest_bucket_key=target_key,
                   source_bucket_name=BUCKET, dest_bucket_name=BUCKET)
    s3.delete_objects(BUCKET, source_key)


@dag(
    dag_id="sales_pipeline",
    description="Load new sales files from MinIO into the PostgreSQL warehouse",
    schedule="*/10 * * * *",    # a new run every 10 minutes
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,              # don't create runs for the time before the DAG was switched on
    max_active_runs=1,          # never two runs at once, so a file can't be processed twice
    default_args={"retries": 2, "retry_delay": timedelta(seconds=30)},
    tags=["sales", "minio", "postgres"],
)
def sales_pipeline():

    # 1. Detect new files. A sensor is a task that waits for something to be true.
    #    mode="reschedule": between checks it frees its worker slot instead of sleeping in it.
    #    soft_fail=True: if nothing arrives before the timeout, the run is marked
    #    "skipped" (nothing to do), not "failed".
    wait_for_files = S3KeySensor(
        task_id="wait_for_files",
        bucket_name=BUCKET,
        bucket_key="incoming/*.csv",
        wildcard_match=True,
        aws_conn_id=MINIO_CONN_ID,
        mode="reschedule",
        poke_interval=30,           # check every 30 seconds
        timeout=1 * 60,             # give up after 9 minutes, before the next run starts
        soft_fail=True,
    )

    @task
    def transform_files():
        """
        Clean every file waiting in incoming/. Clean rows are saved to staging/,
        rejected rows to rejected/. A file that can't be read at all is moved to
        failed/, and the other files carry on.
        """
        from transform import clean_sales, read_sales_csv  # imported here: see note at the end

        s3 = S3Hook(aws_conn_id=MINIO_CONN_ID)
        keys = [key for key in s3.list_keys(BUCKET, prefix="incoming/") if key.endswith(".csv")]

        processed, failed = [], []
        for key in keys:
            name = key.removeprefix("incoming/")
            try:
                clean, rejected, summary = clean_sales(read_sales_csv(read_object(s3, key)))
            except ValueError as error:  # wrong columns, not a CSV, not text, empty file
                log.error("%s can't be read (%s); moving it to failed/", name, error)
                move_object(s3, key, f"failed/{name}")
                failed.append(name)
                continue

            s3.load_string(clean.to_csv(index=False), f"staging/{name}", BUCKET, replace=True)
            if not rejected.empty:
                s3.load_string(rejected.to_csv(index=False), f"rejected/{name}", BUCKET,
                               replace=True)
            log.info("%s: %s", name, summary)
            processed.append({"file": name, **summary})

        # The return value is saved in XCom, so the next tasks know which files to handle
        return {"processed": processed, "failed": failed}

    @task
    def load_to_warehouse(result):
        """
        Insert the staged rows into the sales table, all files in ONE transaction:
        either everything is loaded or nothing is, so a retry can't half-load a file.
        """
        import pandas as pd

        s3 = S3Hook(aws_conn_id=MINIO_CONN_ID)
        conn = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID).get_conn()
        try:
            with conn.cursor() as cursor:
                for file in result["processed"]:
                    staged = read_object(s3, f"staging/{file['file']}")
                    # Read as text: Postgres converts '2026-12-01' to a date, '3' to a number
                    df = pd.read_csv(io.BytesIO(staged), dtype=str, keep_default_na=False)
                    df["source_file"] = file["file"]
                    rows = df[TABLE_COLUMNS].values.tolist()

                    cursor.execute("SELECT count(*) FROM sales")
                    before = cursor.fetchone()[0]
                    cursor.executemany(INSERT_SQL, rows)
                    cursor.execute("SELECT count(*) FROM sales")
                    inserted = cursor.fetchone()[0] - before

                    log.info("%s: %d new rows loaded, %d already in the table",
                             file["file"], inserted, len(rows) - inserted)
            conn.commit()
        except Exception:
            conn.rollback()   # undo every insert from this attempt
            raise
        finally:
            conn.close()

    @task
    def archive_files(result):
        """
        Move loaded files from incoming/ to processed/ and remove their staged copies.
        Runs only after the load succeeded. If any file was unreadable, the run is
        then marked as failed, so someone notices (the good files are already loaded).
        """
        s3 = S3Hook(aws_conn_id=MINIO_CONN_ID)
        for file in result["processed"]:
            move_object(s3, f"incoming/{file['file']}", f"processed/{file['file']}")
            s3.delete_objects(BUCKET, f"staging/{file['file']}")
        log.info("Archived %d file(s)", len(result["processed"]))

        if result["failed"]:
            # AirflowFailException fails the task straight away, without retries:
            # retrying can't fix a broken file.
            raise AirflowFailException(
                f"{len(result['failed'])} file(s) couldn't be read and were moved to failed/: "
                + ", ".join(result["failed"])
            )

    result = transform_files()
    wait_for_files >> result
    load_to_warehouse(result) >> archive_files(result)


sales_pipeline()

# Note: pandas and transform.py are imported inside the tasks, not at the top.
# Airflow re-reads this file every few seconds to look for changes, so heavy
# imports at the top would slow that down for every check.
