"""Copie les tables gold d'un mois dans Postgres.

usage: spark-submit load_postgres.py 2023-01
"""

import os
import sys

import psycopg2
from psycopg2.extras import execute_values

from common import GOLD_TABLES, get_spark, path


def main(month):
    spark = get_spark("load_postgres")
    conn = psycopg2.connect(os.environ["ANALYTICS_DB"])
    with conn, conn.cursor() as cur:  # une seule transaction
        for table in GOLD_TABLES:
            df = spark.read.parquet(path("gold", table, month))
            rows = [(month, *row) for row in df.collect()]  # quelques centaines de lignes max
            cur.execute(f"DELETE FROM {table} WHERE month = %s", (month,))
            columns = ", ".join(["month", *df.columns])
            execute_values(cur, f"INSERT INTO {table} ({columns}) VALUES %s", rows)
            print(f"{table}: {len(rows)} lignes")
    conn.close()


if __name__ == "__main__":
    main(sys.argv[1])
