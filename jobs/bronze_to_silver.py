"""Typage, nettoyage et dédup des trajets d'un mois.

usage: spark-submit bronze_to_silver.py 2023-01
"""

import sys

from pyspark.sql import functions as F

from common import get_spark, path

AMOUNTS = ["fare", "tips", "tolls", "extras", "trip_total"]
MIN_KEPT_RATIO = 0.95


def clean_company(col):
    # "Taxicab Insurance Agency, LLC" et "Taxicab Insurance Agency Llc" = même société
    name = F.regexp_replace(F.upper(col), "[.,]", "")
    name = F.regexp_replace(name, r"\s+(LLC|INC|CORP)$", "")
    return F.coalesce(F.initcap(F.trim(name)), F.lit("Unknown"))


def clean_trips(df):
    df = df.select(
        "trip_id",
        "taxi_id",
        F.to_timestamp("trip_start_timestamp").alias("start_at"),
        F.to_timestamp("trip_end_timestamp").alias("end_at"),
        F.col("trip_seconds").cast("int"),
        F.col("trip_miles").cast("double"),
        F.col("pickup_community_area").cast("int").alias("pickup_area"),
        F.col("dropoff_community_area").cast("int").alias("dropoff_area"),
        *[F.col(c).cast("decimal(10,2)") for c in AMOUNTS],
        F.coalesce("payment_type", F.lit("Unknown")).alias("payment_type"),
        clean_company(F.col("company")).alias("company"),
    )

    # lignes inutilisables : pas d'id, pas de date, montant absent ou aberrant
    df = df.filter(
        F.col("trip_id").isNotNull()
        & F.col("start_at").isNotNull()
        & (F.col("fare") >= 0)
        & F.col("trip_total").between(0, 1000)
    )

    # ~2% des trajets ont une durée à 0 mais ont bien été payés. On les garde pour le revenu
    # et on met la durée à null pour ne pas fausser les moyennes. Pareil pour la distance.
    df = df.withColumn(
        "trip_seconds", F.when(F.col("trip_seconds").between(1, 24 * 3600), F.col("trip_seconds"))
    ).withColumn("trip_miles", F.when(F.col("trip_miles") > 0, F.col("trip_miles")))

    return df.withColumn("trip_date", F.to_date("start_at")).dropDuplicates(["trip_id"])


def main(month):
    spark = get_spark("bronze_to_silver")
    # sans inferSchema tout est lu en string, on caste nous-mêmes
    raw = spark.read.csv(path("bronze", "taxi_trips", month), header=True, escape='"')
    clean_trips(raw).write.mode("overwrite").parquet(path("silver", "taxi_trips", month))

    nb_raw = raw.count()
    nb_clean = spark.read.parquet(path("silver", "taxi_trips", month)).count()
    print(f"{month}: {nb_raw} lignes brutes, {nb_clean} gardées, {nb_raw - nb_clean} supprimées")
    if nb_clean < nb_raw * MIN_KEPT_RATIO:
        raise ValueError("Trop de lignes supprimées, à vérifier")


if __name__ == "__main__":
    main(sys.argv[1])
