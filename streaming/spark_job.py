"""Spark Structured Streaming job: micro-batch DQ + reconciliation.

Reads the same Kafka topic as the Flink job, under its own consumer group,
and answers the audit question Flink does not: how many events arrived per
pickup zone, how many pass the silver-layer cleaning rules, and what clean
revenue they represent — the streaming counterpart of the batch silver
counts (5,443,386 clean of 5,972,150 bronze on the full Jan-Feb 2024 data).

Deduplication: dropDuplicates on (event_id, event_time) with a watermark, so
producer retries/replays do not inflate counts and state stays bounded.
Checkpointing gives recovery of offsets/state; the Parquet sink is
append-mode, so end-to-end delivery is at-least-once with dedup making
replays idempotent at the event grain. No exactly-once claim.

PySpark is imported lazily; the DQ rules themselves live in schema.py and
are unit-tested offline.
"""
from __future__ import annotations

import argparse

from .config import StreamingConfig

EVENT_COLUMNS = [
    "event_id", "event_time", "dropoff_time", "pickup_location_id",
    "dropoff_location_id", "passenger_count", "payment_type",
    "trip_distance_miles", "fare_amount", "total_amount",
    "schema_version", "event_type",
]


def event_schema():
    from pyspark.sql.types import (
        DoubleType, IntegerType, StringType, StructField, StructType,
    )

    return StructType([
        StructField("event_id", StringType()),
        StructField("event_time", StringType()),
        StructField("dropoff_time", StringType()),
        StructField("pickup_location_id", IntegerType()),
        StructField("dropoff_location_id", IntegerType()),
        StructField("passenger_count", IntegerType()),
        StructField("payment_type", IntegerType()),
        StructField("trip_distance_miles", DoubleType()),
        StructField("fare_amount", DoubleType()),
        StructField("total_amount", DoubleType()),
        StructField("schema_version", IntegerType()),
        StructField("event_type", StringType()),
    ])


def build_query(spark, cfg: StreamingConfig, trigger: str = "available_now"):
    """Build (but do not start) the reconciliation streaming query."""
    from pyspark.sql import functions as F

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.bootstrap_servers)
        .option("subscribe", cfg.trips_topic)
        .option("startingOffsets", "earliest")
        .option("kafka.group.id", cfg.spark_group_id)
        .load()
    )
    events = (
        raw.select(F.from_json(F.col("value").cast("string"), event_schema()).alias("e"))
        .select("e.*")
        .withColumn("event_ts", F.to_timestamp("event_time"))
        .withWatermark("event_ts", f"{cfg.allowed_lateness_minutes} minutes")
        .dropDuplicates(["event_id", "event_ts"])
    )
    # Same rules as ingestion/silver_clean.py / TaxiTripEvent.quality_issues().
    is_clean = (
        (F.col("fare_amount") > 0) & (F.col("total_amount") > 0)
        & (F.col("trip_distance_miles") > 0)
        & (F.col("passenger_count") > 0)
        & F.col("payment_type").between(1, 6)
    )
    reconciliation = (
        events.withColumn("is_clean", is_clean)
        .groupBy(
            F.window("event_ts", f"{cfg.window_minutes} minutes").alias("window"),
            "pickup_location_id",
        )
        .agg(
            F.count("*").alias("total_events"),
            F.sum(F.col("is_clean").cast("int")).alias("clean_events"),
            F.sum((~F.col("is_clean")).cast("int")).alias("flagged_events"),
            F.round(F.sum(F.when(F.col("is_clean"), F.col("total_amount")).otherwise(0)), 2)
            .alias("clean_revenue"),
        )
    )
    writer = (
        reconciliation.writeStream.format("parquet")
        .option("path", cfg.spark_output_dir)
        .option("checkpointLocation", cfg.spark_checkpoint_dir)
        .outputMode("append")
    )
    if trigger == "available_now":
        # Process everything currently in the topic, then stop: the right
        # mode for replaying a historical file and reconciling it.
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=trigger)
    return writer


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trigger", default="available_now",
                        help="'available_now' (default) or a processing-time interval like '1 minute'")
    args = parser.parse_args(argv)
    cfg = StreamingConfig.from_env()

    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName("nyc-taxi-spark-reconciliation")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    query = build_query(spark, cfg, trigger=args.trigger).start()
    query.awaitTermination()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
