"""Run on the disposable Olist warehouse in GitHub Actions."""
from contextlib import closing
import os
import subprocess
from uuid import uuid4

import psycopg2


def dbt(*args):
    subprocess.run(["dbt", *args, "--profiles-dir", "."], cwd="dbt_transform", check=True)


def check_sellers(cur):
    # Use distinct keys on every run so old SCD2 history cannot affect this check.
    a, b = uuid4().hex, uuid4().hex
    try:
        cur.execute("""
            insert into bronze.olist_sellers_dataset values
                (%s,1,'x','AA','2025-01-01','run1'), (%s,2,'y','BB','2025-01-01','run1')
        """, (a, b))
        dbt("run", "--select", "stg_sellers")
        dbt("snapshot")
        cur.execute("delete from bronze.olist_sellers_dataset where seller_id = %s", (a,))
        cur.execute("""
            update bronze.olist_sellers_dataset
            set seller_city = 'z', _batch_id = 'run2', _extracted_at = '2025-01-02'
            where seller_id = %s
        """, (b,))
        dbt("run", "--select", "stg_sellers")
        dbt("snapshot")
        # Replay the same source state. No new SCD2 version should appear.
        dbt("snapshot")
        dbt("run", "--select", "dim_location", "dim_seller")
        cur.execute("""
            select seller_id, is_current, city_name
            from gold.dim_seller join gold.dim_location using (location_key)
            where seller_id in (%s, %s)
        """, (a, b))
        rows = cur.fetchall()
        if sorted(rows) != sorted([(a, False, "x"), (b, False, "y"), (b, True, "z")]):
            raise AssertionError(f"Incorrect seller history: {rows!r}")
    finally:
        cur.execute("delete from bronze.olist_sellers_dataset where seller_id in (%s, %s)", (a, b))


def check_order_batches(cur):
    order_id = uuid4().hex
    try:
        cur.execute("""
            insert into bronze.olist_orders_dataset(order_id,_extracted_at,_batch_id)
            values (%s,'2025-01-01','run1'), (%s,'2025-01-02','run2')
        """, (order_id, order_id))
        dbt("test", "--select", "source:bronze.olist_orders_dataset", "--warn-error")
    finally:
        cur.execute("delete from bronze.olist_orders_dataset where order_id = %s", (order_id,))


if __name__ == "__main__":
    if os.environ.get("GITHUB_ACTIONS") != "true" or os.environ["TGT_DB_HOST"] != "localhost":
        raise SystemExit("Only run on the local CI service")
    with closing(psycopg2.connect(
        host=os.environ["TGT_DB_HOST"], port=os.environ["TGT_DB_PORT"],
        user=os.environ["TGT_DB_USER"], password=os.environ["TGT_DB_PASSWORD"],
        dbname=os.environ["TGT_DB_NAME"],
    )) as conn:
        conn.autocommit = True
        with conn.cursor() as cursor:
            check_sellers(cursor)
            check_order_batches(cursor)
