"""Télécharge un mois de trajets depuis l'API SODA et le dépose tel quel en bronze (1 CSV par jour).

usage: python ingest_bronze.py 2023-01
"""

import csv
import io
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta

import boto3
import requests
from botocore.exceptions import ClientError
from requests.adapters import HTTPAdapter, Retry

from common import BUCKET, S3_ACCESS_KEY, S3_ENDPOINT, S3_SECRET_KEY

API_URL = "https://data.cityofchicago.org/resource/wrvz-psew"
PAGE_SIZE = 50000

s3 = boto3.client(
    "s3",
    endpoint_url=S3_ENDPOINT,
    aws_access_key_id=S3_ACCESS_KEY,
    aws_secret_access_key=S3_SECRET_KEY,
    region_name="us-east-1",
)
session = requests.Session()
retry = Retry(total=5, backoff_factor=2, status_forcelist=[429, 500, 502, 503, 504])
session.mount("https://", HTTPAdapter(max_retries=retry))


def get_days(month):
    day = date.fromisoformat(f"{month}-01")
    days = []
    while day.strftime("%Y-%m") == month:
        days.append(day)
        day += timedelta(days=1)
    return days


def call_api(fmt, params):
    response = session.get(f"{API_URL}.{fmt}", params=params, timeout=180)
    response.raise_for_status()
    return response


def date_filter(start, end):
    return f"trip_start_timestamp >= '{start}T00:00:00' and trip_start_timestamp < '{end}T00:00:00'"


def count_rows(content):
    return len(list(csv.reader(io.StringIO(content.decode())))) - 1  # sans le header


def download_day(day):
    content, total, offset = b"", 0, 0
    while True:
        page = call_api(
            "csv",
            {
                "$where": date_filter(day, day + timedelta(days=1)),
                "$order": ":id",
                "$limit": PAGE_SIZE,
                "$offset": offset,
            },
        ).content
        rows = count_rows(page)
        # on garde le header seulement sur la première page
        content += page if offset == 0 else page.split(b"\n", 1)[1]
        total += rows
        offset += PAGE_SIZE
        if rows < PAGE_SIZE:
            return content, total


def ingest_day(day):
    key = f"bronze/taxi_trips/month={day:%Y-%m}/trips_{day}.csv"
    try:
        # déjà téléchargé (retry ou rerun)
        return int(s3.head_object(Bucket=BUCKET, Key=key)["Metadata"]["rows"])
    except ClientError as e:
        if e.response["Error"]["Code"] != "404":
            raise
    content, rows = download_day(day)
    s3.put_object(Bucket=BUCKET, Key=key, Body=content, Metadata={"rows": str(rows)})
    print(f"{key}: {rows} lignes")
    return rows


def main(month):
    if BUCKET not in [b["Name"] for b in s3.list_buckets()["Buckets"]]:
        s3.create_bucket(Bucket=BUCKET)

    days = get_days(month)
    with ThreadPoolExecutor(6) as pool:
        total = sum(pool.map(ingest_day, days))

    # on compare avec le nombre de lignes annoncé par l'API
    where = date_filter(days[0], days[-1] + timedelta(days=1))
    expected = int(call_api("json", {"$select": "count(*) as n", "$where": where}).json()[0]["n"])
    print(f"{month}: {total} lignes en bronze, {expected} dans l'API")
    if total != expected:
        raise ValueError("Il manque des lignes en bronze")


if __name__ == "__main__":
    main(sys.argv[1])
