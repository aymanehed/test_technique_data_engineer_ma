from datetime import datetime
from decimal import Decimal

import pytest

from bronze_to_silver import clean_trips
from silver_to_gold import daily_kpis, hourly_demand, payment_types, pickup_zones

TRIP = {
    "trip_id": "1",
    "taxi_id": "A",
    "trip_start_timestamp": "2023-01-02T08:15:00.000",
    "trip_end_timestamp": "2023-01-02T08:30:00.000",
    "trip_seconds": "600",
    "trip_miles": "3.5",
    "pickup_community_area": "8",
    "dropoff_community_area": "32",
    "fare": "10",
    "tips": "2",
    "tolls": "0",
    "extras": "0",
    "trip_total": "12",
    "payment_type": "Cash",
    "company": "Flash Cab",
}


@pytest.fixture(scope="module")
def clean(spark):
    """Nettoie une liste de trajets, chacun décrit par ses différences avec TRIP."""

    def _clean(*changes):
        rows = [tuple({**TRIP, **change}.values()) for change in changes]
        return clean_trips(spark.createDataFrame(rows, ", ".join(f"{c} string" for c in TRIP)))

    return _clean


@pytest.fixture(scope="module")
def trips(clean):
    return clean(
        {"trip_id": "1"},
        {"trip_id": "2", "trip_seconds": "0", "taxi_id": "B"},
        {"trip_id": "3", "trip_seconds": "1200", "pickup_community_area": None},
    ).cache()


def test_types(clean):
    trip = clean({}).first()
    assert trip.start_at == datetime(2023, 1, 2, 8, 15)
    assert trip.trip_total == Decimal("12.00")
    assert trip.pickup_area == 8


def test_bad_rows_are_removed(clean):
    df = clean(
        {"trip_id": "ok"},
        {"trip_id": None},
        {"trip_id": "no date", "trip_start_timestamp": None},
        {"trip_id": "no total", "trip_total": None},
        {"trip_id": "no fare", "fare": None},
        {"trip_id": "negative fare", "fare": "-5"},
        {"trip_id": "too expensive", "trip_total": "9999"},
    )
    assert [r.trip_id for r in df.collect()] == ["ok"]


def test_duplicates_are_removed(clean):
    assert clean({}, {}, {"trip_id": "2"}).count() == 2


def test_wrong_duration_or_distance_is_null_but_trip_is_kept(clean):
    df = clean(
        {"trip_id": "zero", "trip_seconds": "0", "trip_miles": "0"},
        {"trip_id": "too long", "trip_seconds": "90000"},
    )
    rows = {r.trip_id: r for r in df.collect()}
    assert rows["zero"].trip_seconds is None
    assert rows["zero"].trip_miles is None
    assert rows["zero"].trip_total == Decimal("12.00")
    assert rows["too long"].trip_seconds is None


def test_company_names(clean):
    df = clean(
        {"trip_id": "1", "company": "Taxicab Insurance Agency, LLC"},
        {"trip_id": "2", "company": "Taxicab Insurance Agency Llc"},
        {"trip_id": "3", "company": None},
    )
    companies = {r.trip_id: r.company for r in df.collect()}
    assert companies["1"] == companies["2"] == "Taxicab Insurance Agency"
    assert companies["3"] == "Unknown"


def test_daily_kpis(trips):
    day = daily_kpis(trips).first()
    assert day.trips == 3
    assert day.revenue == Decimal("36.00")
    assert day.avg_duration_min == 15  # (10 + 20) / 2, le trajet à 0 ne compte pas
    assert day.active_taxis == 2


def test_pickup_zones(spark, trips):
    schema = "community_area int, community_area_name string"
    areas = spark.createDataFrame([(8, "NEAR NORTH SIDE")], schema)
    zones = {r.zone: r.trips for r in pickup_zones(trips, areas).collect()}
    assert zones == {"Near North Side": 2, "Unknown": 1}


def test_hourly_demand(trips):
    (row,) = hourly_demand(trips).collect()
    assert (row.hour, row.trips) == (8, 3)


def test_payment_types(trips):
    (row,) = payment_types(trips).collect()
    assert (row.payment_type, row.trips, row.tips) == ("Cash", 3, Decimal("6.00"))
