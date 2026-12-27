"""Calcule les tables d'agrégats pour la BI.

usage: spark-submit silver_to_gold.py 2023-01
"""

import sys

from pyspark.sql import functions as F

from common import get_spark, path

AREAS_CSV = "file:///opt/airflow/data/community_areas.csv"


def nb_trips():
    return F.count("*").alias("trips")


def revenue():
    return F.sum("trip_total").alias("revenue")


def avg_duration():
    return F.round(F.avg("trip_seconds") / 60, 2).alias("avg_duration_min")


def daily_kpis(trips):
    return trips.groupBy("trip_date").agg(
        nb_trips(),
        revenue(),
        F.sum("tips").alias("tips"),
        avg_duration(),
        F.round(F.avg("trip_miles"), 2).alias("avg_miles"),
        F.countDistinct("taxi_id").alias("active_taxis"),
    )


def pickup_zones(trips, areas):
    # left join : la zone est vide pour les trajets hors de Chicago
    return (
        trips.groupBy("pickup_area")
        .agg(nb_trips(), revenue(), avg_duration())
        .join(areas, trips.pickup_area == areas.community_area, "left")
        .select(
            F.coalesce(F.initcap("community_area_name"), F.lit("Unknown")).alias("zone"),
            "trips",
            "revenue",
            "avg_duration_min",
        )
    )


def hourly_demand(trips):
    return trips.groupBy(
        "trip_date",
        F.hour("start_at").alias("hour"),
    ).agg(nb_trips(), revenue())


def payment_types(trips):
    return trips.groupBy("payment_type").agg(nb_trips(), revenue(), F.sum("tips").alias("tips"))


def main(month):
    spark = get_spark("silver_to_gold")
    trips = spark.read.parquet(path("silver", "taxi_trips", month)).cache()
    areas = spark.read.csv(AREAS_CSV, header=True, inferSchema=True)

    tables = {
        "daily_kpis": daily_kpis(trips),
        "pickup_zones": pickup_zones(trips, areas),
        "hourly_demand": hourly_demand(trips),
        "payment_types": payment_types(trips),
    }
    for name, df in tables.items():
        df.coalesce(1).write.mode("overwrite").parquet(path("gold", name, month))
        print(f"gold/{name} ok")


if __name__ == "__main__":
    main(sys.argv[1])
