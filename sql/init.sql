-- exécuté au premier démarrage de postgres (la base "airflow" est créée par docker compose)
CREATE DATABASE analytics;
\connect analytics

CREATE TABLE daily_kpis (
    month            text,
    trip_date        date PRIMARY KEY,
    trips            bigint,
    revenue          numeric(14, 2),
    tips             numeric(14, 2),
    avg_duration_min float,
    avg_miles        float,
    active_taxis     bigint
);

CREATE TABLE pickup_zones (
    month            text,
    zone             text,
    trips            bigint,
    revenue          numeric(14, 2),
    avg_duration_min float,
    PRIMARY KEY (month, zone)
);

CREATE TABLE hourly_demand (
    month     text,
    trip_date date,
    hour      int,
    trips     bigint,
    revenue   numeric(14, 2),
    PRIMARY KEY (trip_date, hour)
);

CREATE TABLE payment_types (
    month        text,
    payment_type text,
    trips        bigint,
    revenue      numeric(14, 2),
    tips         numeric(14, 2),
    PRIMARY KEY (month, payment_type)
);
