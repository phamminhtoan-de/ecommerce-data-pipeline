"""Exercise SCD2 and overlapping order extracts on the disposable CI warehouse."""
import os
import subprocess

import psycopg2


def dbt(*args):
    subprocess.run(["dbt", *args, "--profiles-dir", "."], cwd="dbt_transform", check=True)


if __name__ == "__main__":
    if os.environ.get("GITHUB_ACTIONS") != "true" or os.environ["TGT_DB_HOST"] != "localhost":
        raise SystemExit("Only run on the local CI service")
    conn = psycopg2.connect(
        host=os.environ["TGT_DB_HOST"], port=os.environ["TGT_DB_PORT"],
        user=os.environ["TGT_DB_USER"], password=os.environ["TGT_DB_PASSWORD"],
        dbname=os.environ["TGT_DB_NAME"],
    )
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("""
            insert into bronze.olist_sellers_dataset values
                ('A',1,'x','AA','2025-01-01','run1'), ('B',2,'y','BB','2025-01-01','run1');
            insert into bronze.olist_orders_dataset(order_id,_extracted_at,_batch_id)
                values ('order1','2025-01-01','run1'), ('order1','2025-01-02','run2');
        """)
        dbt("test", "--select", "source:bronze.olist_orders_dataset", "--warn-error")
        dbt("run", "--select", "stg_sellers")
        dbt("snapshot")
        cur.execute("delete from bronze.olist_sellers_dataset where seller_id = 'A'")
        dbt("run", "--select", "stg_sellers")
        dbt("snapshot")
        dbt("run", "--select", "dim_location", "dim_seller")
        cur.execute("""
            select seller_id, is_current, city_name
            from gold.dim_seller join gold.dim_location using (location_key)
            where seller_id in ('A', 'B') order by seller_id
        """)
        assert cur.fetchall() == [("A", False, "x"), ("B", True, "y")]
    conn.close()
