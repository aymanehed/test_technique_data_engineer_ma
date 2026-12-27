import os

from pyspark.sql import SparkSession

BUCKET = "datalake"
S3_ENDPOINT = os.environ["S3_ENDPOINT"]
S3_ACCESS_KEY = os.environ["S3_ACCESS_KEY"]
S3_SECRET_KEY = os.environ["S3_SECRET_KEY"]

GOLD_TABLES = ["daily_kpis", "pickup_zones", "hourly_demand", "payment_types"]


def path(layer, table, month):
    return f"s3a://{BUCKET}/{layer}/{table}/month={month}"


def get_spark(app_name):
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        # les dates du fichier sont en heure locale sans fuseau, on ne veut pas de conversion
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .getOrCreate()
    )
