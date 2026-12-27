"""Lance les 4 jobs à la suite sur le vrai stockage objet et le vrai Postgres.

Seule l'API est remplacée, par un échantillon de vrais trajets du 10 janvier 2023.
Le bucket et le schéma Postgres sont dédiés au test et supprimés à la fin.
"""

import csv
import os
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import psycopg2
import pytest

import bronze_to_silver
import common
import ingest_bronze
import load_postgres
import silver_to_gold

MONTH = "2023-01"
TEST_BUCKET = "datalake-test"
SAMPLE = (Path(__file__).parents[1] / "data" / "trips_2023-01-10.csv").read_bytes()
ROWS = list(csv.DictReader(SAMPLE.decode().splitlines()))
VALID_ROWS = [r for r in ROWS if r["trip_total"]]


def fake_api(fmt, params):
    if fmt == "json":
        return SimpleNamespace(json=lambda: [{"n": str(len(ROWS))}])
    if "2023-01-10T00:00:00' and" in params["$where"]:
        return SimpleNamespace(content=SAMPLE)
    return SimpleNamespace(content=SAMPLE.split(b"\n", 1)[0] + b"\n")  # jour sans trajet


def delete_test_bucket():
    s3 = ingest_bronze.s3
    if TEST_BUCKET not in [b["Name"] for b in s3.list_buckets()["Buckets"]]:
        return
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=TEST_BUCKET):
        for obj in page.get("Contents", []):
            s3.delete_object(Bucket=TEST_BUCKET, Key=obj["Key"])
    s3.delete_bucket(Bucket=TEST_BUCKET)


@pytest.fixture
def db(monkeypatch):
    url = os.environ["ANALYTICS_DB"]
    conn = psycopg2.connect(url)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS test CASCADE")
        cur.execute("CREATE SCHEMA test")
        for table in common.GOLD_TABLES:
            cur.execute(f"CREATE TABLE test.{table} (LIKE public.{table} INCLUDING ALL)")
        cur.execute("SET search_path TO test")
        monkeypatch.setenv("ANALYTICS_DB", f"{url}?options=-csearch_path%3Dtest")
        yield cur
        cur.execute("DROP SCHEMA test CASCADE")
    conn.close()


@pytest.fixture
def bucket(monkeypatch):
    monkeypatch.setattr(common, "BUCKET", TEST_BUCKET)
    monkeypatch.setattr(ingest_bronze, "BUCKET", TEST_BUCKET)
    monkeypatch.setattr(ingest_bronze, "call_api", fake_api)
    delete_test_bucket()
    yield
    delete_test_bucket()


def run_pipeline():
    for job in (ingest_bronze, bronze_to_silver, silver_to_gold, load_postgres):
        job.main(MONTH)


def read_tables(cur):
    tables = {}
    for table in common.GOLD_TABLES:
        cur.execute(f"SELECT * FROM {table} ORDER BY 1, 2, 3")
        tables[table] = cur.fetchall()
    return tables


def test_pipeline_end_to_end_and_rerun(spark, bucket, db, monkeypatch):
    # le job rejette au-delà de 5% de lignes supprimées, l'échantillon en contient exprès plus
    monkeypatch.setattr(bronze_to_silver, "MIN_KEPT_RATIO", 0.8)
    run_pipeline()

    expected = (len(VALID_ROWS), sum(Decimal(r["trip_total"]) for r in VALID_ROWS))
    for table in common.GOLD_TABLES:
        db.execute(f"SELECT sum(trips), sum(revenue) FROM {table}")
        assert db.fetchone() == expected, table

    # relancer le même mois ne doit rien changer
    first_run = read_tables(db)
    run_pipeline()
    assert read_tables(db) == first_run


def test_silver_fails_when_too_many_rows_are_dropped(spark, bucket, db):
    ingest_bronze.main(MONTH)
    with pytest.raises(ValueError, match="lignes supprimées"):
        bronze_to_silver.main(MONTH)
