"""Bronze GPS + timetable -> when each vehicle really passed each stop, and how late.

    uv run --group spark batch/delays.py

Method: for every scheduled stop of a line + brigade, take the GPS reading closest
to the stop (within MAX_DISTANCE_M, around the scheduled time). The result is
rebuilt from bronze on every run, so re-running never duplicates rows.
"""

from __future__ import annotations

import os
from datetime import timedelta
from functools import reduce

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

LAKE_PATH = os.getenv("LAKE_PATH", "data/lake")
TZ = "Europe/Warsaw"

MAX_DISTANCE_M = 100  # a bus at 30 km/h moves ~80 m between two 10 s readings
MAX_EARLY_S = 10 * 60
MAX_LATE_S = 30 * 60
VISIT_BREAK_S = 120  # longer gap near the same stop = the vehicle came back
MAX_GAP_S = 30  # a longer silence after the stop: departure time unknown


def strip_zeros(column: str):
    """Trams report brigade "014", the timetable says "14"."""
    return F.regexp_replace(column, "^0+", "")


def snapshot_for_each_date(calendar_dates: DataFrame, dates: list) -> dict:
    """{service date: snapshot to use}. The newest snapshot taken on or before that day
    that knows the day; a later download no longer contains past days."""
    known = calendar_dates.select("snapshot_date", F.to_date("date", "yyyyMMdd").alias("d")).distinct()
    rows = (
        known.where(F.col("d").isin(dates) & (F.col("snapshot_date") <= F.col("d")))
        .groupBy("d")
        .agg(F.max("snapshot_date").alias("snapshot"))
        .collect()
    )
    return {row["d"]: row["snapshot"] for row in rows}


def scheduled_stops(trips, stop_times, stops, calendar_dates, service_dates) -> DataFrame:
    """One row per (date, trip, stop) with the scheduled time as local epoch seconds."""
    services = calendar_dates.where(F.col("exception_type") == "1").select(
        "service_id", F.to_date("date", "yyyyMMdd").alias("service_date")
    ).join(F.broadcast(service_dates), "service_date")
    first_stop = Window.partitionBy("trip_id")
    in_order = Window.partitionBy("service_date", "trip_id").orderBy("seq")
    times = stop_times.withColumn("seq", F.col("stop_sequence").cast("int")).withColumns(
        {"is_first": F.col("seq") == F.min("seq").over(first_stop), "is_last": F.col("seq") == F.max("seq").over(first_stop)}
    )
    return (
        trips.select("trip_id", "service_id", F.col("route_id").alias("line"), "brigade", "trip_headsign")
        .join(services, "service_id")
        .join(times.select("trip_id", "stop_id", "seq", "arrival_s", "departure_s", "is_first", "is_last"), "trip_id")
        .join(
            stops.select(
                "stop_id",
                "stop_name",
                F.col("stop_lat").cast("double").alias("stop_lat"),
                F.col("stop_lon").cast("double").alias("stop_lon"),
            ),
            "stop_id",
        )
        # the previous stop of the trip tells which way it goes past this one
        .withColumn("prev_lat", F.lag("stop_lat").over(in_order))
        .withColumn("prev_lon", F.lag("stop_lon").over(in_order))
        # at the first stop vehicles wait, so "closest reading" says nothing
        .where(~F.col("is_first"))
        # arrival_s may exceed 24 h: the trip then runs past midnight
        .withColumn("scheduled_s", F.unix_timestamp(F.col("service_date").cast("timestamp")) + F.col("arrival_s"))
        .withColumn("scheduled_dep_s", F.col("scheduled_s") - F.col("arrival_s") + F.col("departure_s"))
        .drop("is_first", "arrival_s", "departure_s", "service_id")
    )


def local_positions(bronze: DataFrame) -> DataFrame:
    local = F.from_utc_timestamp("gps_time", TZ)
    track = Window.partitionBy("vehicle_type", "vehicle_number").orderBy("gps_time")
    moved = bronze.withColumns(
        {"from_lat": F.lag("lat").over(track), "from_lon": F.lag("lon").over(track)}
    )
    moved = moved.withColumn("next_time", F.lead("gps_time").over(track))
    return moved.select(
        "vehicle_type",
        "vehicle_number",
        "line",
        strip_zeros("brigade").alias("brigade"),
        "lat",
        "lon",
        "from_lat",
        "from_lon",
        F.unix_timestamp(local).alias("gps_s"),
        # seconds until this vehicle reported again (null: no later data)
        (F.unix_timestamp("next_time") - F.unix_timestamp("gps_time")).alias("gap_after_s"),
        F.to_date(local).alias("local_date"),
    )


def stop_arrivals(positions: DataFrame, schedule: DataFrame) -> DataFrame:
    """First find real visits of a stop in the GPS data, then give each to one trip."""
    # metres between two nearby points (flat-earth approximation, fine for 100 m)
    dy = (F.col("lat") - F.col("stop_lat")) * 111_320
    dx = (F.col("lon") - F.col("stop_lon")) * 111_320 * F.cos(F.radians("stop_lat"))
    served = schedule.select("line", "brigade", "stop_id", "stop_lat", "stop_lon", "prev_lat", "prev_lon").distinct()
    # > 0 when the vehicle moves the same way as the line between previous and this stop
    scale = F.cos(F.radians("stop_lat"))
    same_way = (F.col("lat") - F.col("from_lat")) * (F.col("stop_lat") - F.col("prev_lat")) + (
        F.col("lon") - F.col("from_lon")
    ) * (F.col("stop_lon") - F.col("prev_lon")) * scale * scale
    near = (
        positions.join(served, ["line", "brigade"])
        .withColumn("distance_m", F.sqrt(dx * dx + dy * dy))
        .where(F.col("distance_m") <= MAX_DISTANCE_M)
        .withColumn("same_way", same_way > 0)
    )
    # readings near a stop with no long break between them are one visit
    at_stop = Window.partitionBy(
        "vehicle_type", "vehicle_number", "line", "brigade", "stop_id", "prev_lat", "prev_lon"
    )
    in_time = at_stop.orderBy("gps_s")
    visit = ["vehicle_type", "vehicle_number", "line", "brigade", "stop_id", "prev_lat", "prev_lon", "visit_no"]
    closest = Window.partitionBy(*visit).orderBy("distance_m", "gps_s")
    whole = Window.partitionBy(*visit)
    visits = (
        near.withColumn("new", (F.col("gps_s") - F.lag("gps_s").over(in_time) > VISIT_BREAK_S).cast("int"))
        .withColumn("visit_no", F.sum(F.coalesce("new", F.lit(0))).over(in_time))
        # departure = last reading near the stop, standing readings included.
        # Trusted only if the vehicle reported again soon after leaving.
        .withColumn("last", F.max(F.struct("gps_s", F.coalesce("gap_after_s", F.lit(10**9)).alias("gap"))).over(whole))
        .withColumn("left_s", F.col("last.gps_s"))
        .withColumn("departure_known", F.col("last.gap") <= MAX_GAP_S)
        .where("same_way")
        .withColumn("rank", F.row_number().over(closest))
        .where("rank = 1")
        .drop("new", "rank", "stop_lat", "stop_lon", "from_lat", "from_lon", "same_way", "last", "gap_after_s")
    )
    # one visit belongs to one trip: the one scheduled nearest to it ...
    matched = (
        visits.join(schedule, ["line", "brigade", "stop_id", "prev_lat", "prev_lon"])
        .withColumn("delay_s", F.col("gps_s") - F.col("scheduled_s"))
        .where(F.col("delay_s").between(-MAX_EARLY_S, MAX_LATE_S))
    )
    per_visit = Window.partitionBy(*visit).orderBy(F.abs("delay_s"), "scheduled_s")
    # ... and one scheduled stop of a trip gets one visit
    per_stop = Window.partitionBy("vehicle_type", "vehicle_number", "trip_id", "service_date", "seq").orderBy(
        F.abs("delay_s"), "distance_m"
    )
    return (
        matched.withColumn("a", F.row_number().over(per_visit))
        .where("a = 1")
        .withColumn("b", F.row_number().over(per_stop))
        .where("b = 1")
        .select(
            "service_date", "vehicle_type", "vehicle_number", "line", "brigade", "trip_id",
            "trip_headsign", F.col("seq").alias("stop_sequence"), "stop_id", "stop_name", "stop_lat", "stop_lon",
            F.timestamp_seconds("scheduled_s").alias("scheduled_local"),
            F.timestamp_seconds("gps_s").alias("actual_local"),
            "delay_s", F.round("distance_m").alias("distance_m"),
            F.timestamp_seconds("scheduled_dep_s").alias("scheduled_departure_local"),
            F.timestamp_seconds("left_s").alias("actual_departure_local"),
            (F.col("left_s") - F.col("scheduled_dep_s")).alias("departure_delay_s"),
            "departure_known", "is_last",
        )
    )


def build_spark() -> SparkSession:
    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.appName("delays")
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # local Warsaw times are stored as-is, so no further conversion here
        .config("spark.sql.session.timeZone", "UTC")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("ERROR")

    def read(path: str) -> DataFrame:
        return spark.read.format("delta").load(f"{LAKE_PATH}/{path}")

    positions = local_positions(read("bronze/vehicle_positions")).cache()
    trips, stop_times, stops, calendar_dates = (
        read(f"reference/{name}") for name in ("trips", "stop_times", "stops", "calendar_dates")
    )
    # a night trip belongs to the previous service date
    local_dates = [r[0] for r in positions.select("local_date").distinct().collect()]
    dates = sorted({d - timedelta(days=back) for d in local_dates for back in (0, 1)})
    snapshots = snapshot_for_each_date(calendar_dates, dates)
    if not snapshots:
        raise SystemExit("No timetable for the GPS dates - run batch/reference_data.py on the day you collect.")
    print("timetable used (service date -> snapshot):", {str(d): str(v) for d, v in sorted(snapshots.items())})

    # only trips of lines + brigades that actually appear in the GPS data
    seen = positions.select("line", "brigade").distinct()
    wanted = F.broadcast(seen.withColumnRenamed("line", "route_id"))
    schedules = []
    for service_date, snapshot in snapshots.items():
        day = lambda table: table.where(F.col("snapshot_date") == F.lit(snapshot))
        schedules.append(
            scheduled_stops(
                day(trips).join(wanted, ["route_id", "brigade"], "left_semi"),
                day(stop_times),
                day(stops),
                day(calendar_dates),
                spark.createDataFrame([(service_date,)], "service_date DATE"),
            )
        )
    schedule = reduce(DataFrame.unionByName, schedules)

    stop_arrivals(positions, schedule).write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(
        f"{LAKE_PATH}/silver/stop_arrivals"
    )

    result = read("silver/stop_arrivals")
    matched = seen.join(schedule.select("line", "brigade").distinct(), ["line", "brigade"]).count()
    print(f"\nline+brigade found in timetable: {matched} of {seen.count()}")
    print(f"stop arrivals: {result.count()}")
    result.groupBy("vehicle_type").agg(
        F.count("*").alias("arrivals"),
        F.percentile_approx("delay_s", 0.5).alias("median_delay_s"),
        F.round(F.avg((F.col("delay_s") > 180).cast("int")) * 100, 1).alias("pct_over_3min"),
    ).show()
    result.select("vehicle_type", "line", "brigade", "stop_name", "scheduled_local", "actual_local", "delay_s").orderBy(
        F.desc("actual_local")
    ).show(8, truncate=False)


if __name__ == "__main__":
    main()
