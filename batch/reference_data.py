"""Timetable (GTFS) and weather -> Delta tables next to bronze.

    uv run --group spark batch/reference_data.py

Run it on every day you collect GPS data: the published timetable only looks
forward, so yesterday's version cannot be downloaded again. Running it twice on
one day replaces that day's snapshot instead of duplicating it.
"""

from __future__ import annotations

import os
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import requests
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

GTFS_URL = os.getenv("GTFS_URL", "https://mkuran.pl/gtfs/warsaw.zip")
WEATHER_URL = "https://api.open-meteo.com/v1/forecast"
LAKE_PATH = os.getenv("LAKE_PATH", "data/lake")
DOWNLOAD_DIR = Path(os.getenv("GTFS_DIR", "data/gtfs"))

GTFS_FILES = ("routes", "stops", "trips", "stop_times")
# which service_id runs on which date; a feed may ship one or both of these
CALENDAR_FILES = ("calendar", "calendar_dates")


def download_gtfs(snapshot: str) -> Path:
    """Keep every day's zip: it is the only copy of that day's timetable."""
    DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)
    zip_path = DOWNLOAD_DIR / f"warsaw_{snapshot}.zip"
    with requests.get(GTFS_URL, stream=True, timeout=120) as response:
        response.raise_for_status()
        part = zip_path.with_suffix(".part")
        with open(part, "wb") as out:
            for chunk in response.iter_content(1 << 20):
                out.write(chunk)
    part.replace(zip_path)
    target = DOWNLOAD_DIR / "extracted" / snapshot
    with zipfile.ZipFile(zip_path) as archive:
        wanted = [f"{name}.txt" for name in GTFS_FILES]
        wanted += [f"{n}.txt" for n in CALENDAR_FILES if f"{n}.txt" in archive.namelist()]
        archive.extractall(target, members=wanted)
    return target


def read_gtfs(spark: SparkSession, folder: Path, name: str) -> DataFrame:
    # everything as text: ids like "09" must keep their leading zero
    return spark.read.csv(str(folder / f"{name}.txt"), header=True, escape='"')


def seconds_of_day(column: str):
    """GTFS "25:10:00" means 01:10 the next night, so this is not a timestamp."""
    parts = F.split(column, ":")
    return parts[0].cast("int") * 3600 + parts[1].cast("int") * 60 + parts[2].cast("int")


def timetable_tables(spark: SparkSession, folder: Path) -> dict[str, DataFrame]:
    # GPS data has brigade "9", GTFS has "09". The date of a trip is not parsed
    # from service_id (its format varies) - join it with the calendar tables.
    trips = read_gtfs(spark, folder, "trips").withColumn(
        "brigade", F.regexp_replace("block_short_name", "^0+", "")
    )
    stop_times = read_gtfs(spark, folder, "stop_times").withColumns(
        {"arrival_s": seconds_of_day("arrival_time"), "departure_s": seconds_of_day("departure_time")}
    )
    calendars = {
        name: read_gtfs(spark, folder, name)
        for name in CALENDAR_FILES
        if (folder / f"{name}.txt").exists()
    }
    return {
        **calendars,
        "routes": read_gtfs(spark, folder, "routes"),
        "stops": read_gtfs(spark, folder, "stops"),
        "trips": trips,
        "stop_times": stop_times,
    }


def weather_table(spark: SparkSession) -> DataFrame:
    response = requests.get(
        WEATHER_URL,
        params={
            "latitude": 52.23,
            "longitude": 21.01,
            "hourly": "temperature_2m,precipitation,snowfall,wind_speed_10m",
            "past_days": 7,
            "forecast_days": 1,
            "timezone": "UTC",
        },
        timeout=60,
    )
    response.raise_for_status()
    hourly = response.json()["hourly"]
    columns = list(hourly)
    rows = list(zip(*(hourly[c] for c in columns)))
    schema = "time STRING, " + ", ".join(f"{c} DOUBLE" for c in columns[1:])
    rows = [(r[0], *(None if v is None else float(v) for v in r[1:])) for r in rows]
    return spark.createDataFrame(rows, schema).withColumn("time", F.to_timestamp("time"))


def build_spark() -> SparkSession:
    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.appName("reference-data")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def save(df: DataFrame, name: str, snapshot: str) -> None:
    """One snapshot per day; a re-run overwrites only that day (idempotent)."""
    (
        df.withColumn("snapshot_date", F.to_date(F.lit(snapshot)))
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"snapshot_date = '{snapshot}'")
        .partitionBy("snapshot_date")
        .save(f"{LAKE_PATH}/reference/{name}")
    )


def main() -> None:
    snapshot = datetime.now(timezone.utc).date().isoformat()
    print(f"downloading timetable {GTFS_URL} ...")
    folder = download_gtfs(snapshot)

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    tables = timetable_tables(spark, folder)
    tables["weather"] = weather_table(spark)
    for name, df in tables.items():
        save(df, name, snapshot)
        saved = spark.read.format("delta").load(f"{LAKE_PATH}/reference/{name}")
        print(f"{name:>10}: {saved.where(F.col('snapshot_date') == snapshot).count():>9} rows")

    if "calendar_dates" in tables:
        dates = tables["calendar_dates"].agg(F.min("date"), F.max("date")).first()
    else:
        dates = tables["calendar"].agg(F.min("start_date"), F.max("end_date")).first()
    print(f"timetable covers: {dates[0]} .. {dates[1]}")


if __name__ == "__main__":
    main()
