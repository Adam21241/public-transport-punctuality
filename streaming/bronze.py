"""Kafka -> Delta "bronze": raw vehicle readings, without repeated ones.

    uv run --group spark streaming/bronze.py          # runs until Ctrl+C
    uv run --group spark streaming/bronze.py --once   # catch up and exit

Settings (env): KAFKA_BOOTSTRAP, KAFKA_TOPIC, BRONZE_PATH, CHECKPOINT_PATH.
"""

from __future__ import annotations

import argparse
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "ztm.vehicle_positions")
BRONZE_PATH = os.getenv("BRONZE_PATH", "data/lake/bronze/vehicle_positions")
CHECKPOINT_PATH = os.getenv("CHECKPOINT_PATH", "data/lake/_checkpoints/bronze_vehicle_positions")

# How long a reading is remembered in order to drop its repeats.
DEDUP_WINDOW = "10 minutes"

MESSAGE_SCHEMA = """
    fetched_at STRING,
    vehicle_type STRING,
    vehicle STRUCT<Lines: STRING, Lon: DOUBLE, VehicleNumber: STRING,
                   Time: STRING, Lat: DOUBLE, Brigade: STRING>
"""


def to_bronze(messages: DataFrame) -> DataFrame:
    """Parse Kafka messages and drop repeated readings. No cleaning beyond that."""
    parsed = messages.select(
        F.col("value").cast("string").alias("raw_value"),
        F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA).alias("m"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
    ).select(
        F.col("m.vehicle_type").alias("vehicle_type"),
        F.col("m.vehicle.VehicleNumber").alias("vehicle_number"),
        F.col("m.vehicle.Lines").alias("line"),
        F.col("m.vehicle.Brigade").alias("brigade"),
        F.col("m.vehicle.Lat").alias("lat"),
        F.col("m.vehicle.Lon").alias("lon"),
        # the API reports Warsaw local time without a time zone
        F.to_utc_timestamp(F.to_timestamp("m.vehicle.Time"), "Europe/Warsaw").alias("gps_time"),
        F.to_timestamp("m.fetched_at").alias("fetched_at"),
        "kafka_partition",
        "kafka_offset",
        "raw_value",
    )
    # The watermark is on fetched_at, not gps_time: parked vehicles keep sending
    # hours-old GPS times, which a gps_time watermark would treat as late data.
    return (
        parsed.withWatermark("fetched_at", DEDUP_WINDOW)
        .dropDuplicatesWithinWatermark(["vehicle_type", "vehicle_number", "gps_time"])
        .withColumn("date", F.to_date("fetched_at"))
    )


def build_spark() -> SparkSession:
    import pyspark
    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.appName("bronze-vehicle-positions")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "3")  # small local data
    )
    kafka_connector = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"
    return configure_spark_with_delta_pip(builder, extra_packages=[kafka_connector]).getOrCreate()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--once", action="store_true", help="process what is in Kafka, then exit")
    args = parser.parse_args()

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    messages = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")  # only used on the very first run
        .load()
    )
    writer = (
        to_bronze(messages)
        .writeStream.format("delta")
        .outputMode("append")
        .partitionBy("date")
        .option("checkpointLocation", CHECKPOINT_PATH)
    )
    writer = writer.trigger(availableNow=True) if args.once else writer.trigger(processingTime="10 seconds")
    query = writer.start(BRONZE_PATH)

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        query.stop()

    table = spark.read.format("delta").load(BRONZE_PATH)
    print(f"\nrows in bronze: {table.count()}")
    table.drop("raw_value").orderBy(F.desc("fetched_at")).show(5, truncate=False)


if __name__ == "__main__":
    main()
