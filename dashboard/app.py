"""Local dashboard over the delays table.

    uv run --group dashboard streamlit run dashboard/app.py

Reads Delta directly (no Spark). Recompute the data with batch/delays.py,
then press "Odśwież".
"""

from __future__ import annotations

import os

import pandas as pd
import streamlit as st
from deltalake import DeltaTable

TABLE = f"{os.getenv('LAKE_PATH', 'data/lake')}/silver/stop_arrivals"
LATE_S = 180
COLUMNS = ["service_date", "vehicle_type", "line", "stop_id", "stop_name", "stop_lat", "stop_lon",
           "scheduled_local", "actual_local", "delay_s"]


@st.cache_data(ttl=300)
def load() -> pd.DataFrame:
    df = DeltaTable(TABLE).to_pandas(columns=COLUMNS)
    # stored as Warsaw wall-clock time; drop the time zone label so it is not shifted
    for column in ("scheduled_local", "actual_local"):
        if df[column].dt.tz is not None:
            df[column] = df[column].dt.tz_localize(None)
    df["delay_min"] = df["delay_s"] / 60
    df["late"] = df["delay_s"] > LATE_S
    return df


def colour(delay_min: float) -> str:
    if delay_min > 3:
        return "#d62728"  # late
    if delay_min > 1:
        return "#ff9f1c"
    if delay_min < -1:
        return "#1f77b4"  # early
    return "#2ca02c"


def main() -> None:
    st.set_page_config(page_title="Punktualność WTP", layout="wide")
    st.title("Punktualność komunikacji w Warszawie")
    if st.button("Odśwież"):
        load.clear()

    try:
        df = load()
    except Exception as exc:  # no table yet, or delays.py is rewriting it
        st.error(f"Nie mogę odczytać {TABLE}. Uruchom najpierw batch/delays.py. ({exc})")
        return
    if df.empty:
        st.warning("Tabela jest pusta.")
        return

    left, right = st.columns(2)
    dates = sorted(df["service_date"].unique())
    day = left.selectbox("Dzień", ["wszystkie", *map(str, dates)])
    kinds = right.multiselect("Pojazdy", ["bus", "tram"], default=["bus", "tram"])
    if day != "wszystkie":
        df = df[df["service_date"].astype(str) == day]
    df = df[df["vehicle_type"].isin(kinds)]
    if df.empty:
        st.warning("Brak danych dla tego wyboru.")
        return

    a, b, c = st.columns(3)
    a.metric("Przejazdy przez przystanki", f"{len(df):,}".replace(",", " "))
    b.metric("Mediana opóźnienia", f"{df['delay_s'].median():.0f} s")
    c.metric("Spóźnione ponad 3 min", f"{df['late'].mean():.1%}")
    st.caption(f"Przejazdy zaobserwowane od {df['actual_local'].min():%d.%m %H:%M} do {df['actual_local'].max():%d.%m %H:%M}")
    suspicious = (df["delay_min"] > 15).sum()
    st.caption(f"Spóźnienie ponad 15 min: {suspicious} przejazdów ({suspicious / len(df):.1%}) - część może być źle dopasowana.")

    min_n = st.slider("Minimum przejazdów, żeby linia/przystanek się liczyły", 1, 100, 20)

    st.subheader("Najbardziej spóźnione linie")
    lines = df.groupby("line").agg(n=("delay_min", "size"), median_min=("delay_min", "median"), late=("late", "mean"))
    worst = lines[lines["n"] >= min_n].sort_values(["late", "median_min"], ascending=False).head(15)
    st.bar_chart((worst["late"] * 100).rename("% spóźnionych > 3 min"), sort=False)

    st.subheader("Opóźnienie w ciągu dnia (mediana, minuty)")
    # by the time the vehicle was SEEN: grouping by scheduled time would leave only
    # very late vehicles for hours before the collection started
    slots = df.groupby(df["actual_local"].dt.floor("5min"))["delay_min"].agg(["median", "size"])
    st.line_chart(slots.loc[slots["size"] >= 30, "median"])

    st.subheader("Przystanki na mapie")
    st.caption("zielony: o czasie · pomarańczowy: 1-3 min · czerwony: ponad 3 min · niebieski: przed czasem")
    stops = df.groupby(["stop_id", "stop_name"], as_index=False).agg(
        lat=("stop_lat", "first"), lon=("stop_lon", "first"), n=("delay_min", "size"), median_min=("delay_min", "median")
    )
    stops = stops[stops["n"] >= min(min_n, 5)].copy()
    stops["colour"] = stops["median_min"].map(colour)
    st.map(stops, latitude="lat", longitude="lon", color="colour", size=40)

    st.subheader("Najgorsze przystanki")
    table = stops[stops["n"] >= min_n].sort_values("median_min", ascending=False).head(20)
    st.dataframe(
        table[["stop_name", "n", "median_min"]].rename(
            columns={"stop_name": "przystanek", "n": "przejazdy", "median_min": "mediana (min)"}
        ),
        hide_index=True,
    )


main()
