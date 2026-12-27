import os

import altair as alt
import pandas as pd
import psycopg2
import streamlit as st

DAYS = ["Lun", "Mar", "Mer", "Jeu", "Ven", "Sam", "Dim"]
BLUE = "#257de0"

st.set_page_config(page_title="Taxis de Chicago", layout="wide")


@st.cache_data(ttl=60)
def load(table):
    conn = psycopg2.connect(os.environ["ANALYTICS_DB"])
    with conn.cursor() as cur:
        cur.execute(f"SELECT * FROM {table}")
        df = pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])
    conn.close()
    if "revenue" in df:
        df["revenue"] = df["revenue"].astype(float)
    return df


def fmt(n, decimals=0):
    return f"{n:,.{decimals}f}".replace(",", " ").replace(".", ",")


st.title("Taxis de Chicago")

daily = load("daily_kpis")
if daily.empty:
    st.info("Pas encore de données, le pipeline tourne : http://localhost:8080")
    st.stop()

all_months = sorted(daily["month"].unique())
months = st.multiselect("Mois", all_months, default=all_months) or all_months


def load_months(table):
    df = load(table)
    return df[df["month"].isin(months)].copy()


daily = load_months("daily_kpis").sort_values("trip_date")
zones = load_months("pickup_zones")
hourly = load_months("hourly_demand")
payments = load_months("payment_types")

trips, revenue = daily["trips"].sum(), daily["revenue"].sum()
c1, c2, c3 = st.columns(3)
c1.metric("Revenu total", f"{fmt(revenue / 1e6, 2)} M$")
c2.metric("Trajets", fmt(trips))
c3.metric("Revenu moyen par trajet", f"{fmt(revenue / trips, 2)} $")

left, right = st.columns(2)
with left:
    st.subheader("Revenu par jour ($)")
    st.line_chart(daily, x="trip_date", y="revenue", x_label="", y_label="", color=BLUE)
with right:
    st.subheader("Durée moyenne des trajets (min)")
    st.line_chart(daily, x="trip_date", y="avg_duration_min", x_label="", y_label="", color=BLUE)

with left:
    st.subheader("Top 10 des zones de prise en charge")
    known = zones[zones["zone"] != "Unknown"]
    top = known.groupby("zone", as_index=False)["trips"].sum().nlargest(10, "trips")
    st.altair_chart(
        alt.Chart(top)
        .mark_bar(color=BLUE)
        .encode(
            x=alt.X("trips:Q", title="Trajets"),
            y=alt.Y("zone:N", sort="-x", title=None),
            tooltip=["zone", "trips"],
        )
        .properties(height=320)
    )
with right:
    st.subheader("Trajets moyens par jour et heure")
    hourly["jour"] = pd.to_datetime(hourly["trip_date"]).dt.dayofweek.map(lambda d: DAYS[d])
    heatmap = hourly.groupby(["jour", "hour"], as_index=False)["trips"].mean().round()
    st.altair_chart(
        alt.Chart(heatmap)
        .mark_rect()
        .encode(
            x=alt.X("hour:O", title="Heure", axis=alt.Axis(labelAngle=0)),
            y=alt.Y("jour:N", sort=DAYS, title=None),
            color=alt.Color("trips:Q", title="Trajets", scale=alt.Scale(scheme="blues")),
            tooltip=["jour", "hour", "trips"],
        )
        .properties(height=320)
    )

st.subheader("Moyens de paiement")
by_payment = payments.groupby("payment_type", as_index=False)[["trips", "revenue"]].sum()
by_payment = by_payment.sort_values("trips", ascending=False)
st.dataframe(
    by_payment.style.format({"trips": fmt, "revenue": fmt}),
    column_config={"payment_type": "Paiement", "trips": "Trajets", "revenue": "Revenu ($)"},
    hide_index=True,
)
