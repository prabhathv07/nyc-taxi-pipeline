"""Streaming configuration, validated in pure Python before any client starts."""
from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class StreamingConfig:
    bootstrap_servers: str = "localhost:9092"
    trips_topic: str = "taxi.trips.v1"
    demand_topic: str = "taxi.zone_demand.v1"
    flink_group_id: str = "taxi-flink-demand"
    spark_group_id: str = "taxi-spark-reconciliation"
    window_minutes: int = 15
    allowed_lateness_minutes: int = 5
    spark_checkpoint_dir: str = "streaming/checkpoints/spark-reconciliation"
    spark_output_dir: str = "streaming/output/reconciliation"

    @classmethod
    def from_env(cls) -> "StreamingConfig":
        cfg = cls(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", cls.bootstrap_servers),
            trips_topic=os.getenv("TAXI_TRIPS_TOPIC", cls.trips_topic),
            demand_topic=os.getenv("TAXI_DEMAND_TOPIC", cls.demand_topic),
            window_minutes=int(os.getenv("TAXI_WINDOW_MINUTES", cls.window_minutes)),
            allowed_lateness_minutes=int(
                os.getenv("TAXI_ALLOWED_LATENESS_MINUTES", cls.allowed_lateness_minutes)
            ),
            spark_checkpoint_dir=os.getenv("SPARK_CHECKPOINT_DIR", cls.spark_checkpoint_dir),
            spark_output_dir=os.getenv("SPARK_OUTPUT_DIR", cls.spark_output_dir),
        )
        cfg.validate()
        return cfg

    def validate(self) -> None:
        if not self.bootstrap_servers.strip():
            raise ValueError("bootstrap_servers must not be empty")
        for name in ("trips_topic", "demand_topic"):
            topic = getattr(self, name)
            if not topic or any(c.isspace() for c in topic):
                raise ValueError(f"{name} must be a non-empty topic name without spaces")
        if self.trips_topic == self.demand_topic:
            raise ValueError("trips_topic and demand_topic must differ")
        if self.window_minutes <= 0:
            raise ValueError("window_minutes must be positive")
        if self.allowed_lateness_minutes < 0:
            raise ValueError("allowed_lateness_minutes must not be negative")
        if self.flink_group_id == self.spark_group_id:
            # Separate consumer groups are the point: each engine reads the
            # full topic independently instead of splitting partitions.
            raise ValueError("Flink and Spark must use different consumer groups")
