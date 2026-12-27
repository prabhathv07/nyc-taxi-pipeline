"""Apache Flink job: real-time pickup-zone demand/revenue from Kafka.

Why Flink here (and Spark too): Flink is the low-latency, event-at-a-time
engine — it maintains keyed window state per pickup zone and emits each
15-minute demand window as its watermark passes. The Spark Structured
Streaming job reads the same topic independently (different consumer group)
for micro-batch data-quality/reconciliation, which is a batch-shaped audit
problem. Same events, two different questions; neither replaces the other.

Semantics: event time = pickup timestamp, bounded-out-of-orderness watermark
(allowed lateness), tumbling windows. Late events past the watermark are
dropped by default (counted in the pure-Python mirror in aggregates.py).
Checkpointing is enabled; with Kafka offsets committed on checkpoint this is
at-least-once into the print/Kafka sink unless a transactional sink is added,
so no exactly-once claim is made.

PyFlink is imported lazily: unit tests cover the shared aggregation logic in
aggregates.py without a Flink install.
"""
from __future__ import annotations

import argparse
import json

from .aggregates import ZoneWindowAggregate
from .config import StreamingConfig
from .schema import TaxiTripEvent


def parse_event(payload: str) -> TaxiTripEvent:
    return TaxiTripEvent.from_json(payload)


class _DemandAggregate:
    """Flink AggregateFunction over the shared ZoneWindowAggregate logic.
    Defined as a plain class here; wrapped with pyflink types in build_job()
    so this module imports without PyFlink installed."""

    def __init__(self, window_minutes: int = 15):
        self.window_minutes = window_minutes

    def create_accumulator(self):
        return None  # created on first event, when zone/window are known

    def add(self, event: TaxiTripEvent, accumulator):
        if accumulator is None:
            from datetime import timedelta

            from .aggregates import WindowedDemandAggregator

            start = WindowedDemandAggregator(window_minutes=self.window_minutes)._window_start(event.event_dt)
            accumulator = ZoneWindowAggregate(
                pickup_location_id=event.pickup_location_id,
                window_start=start,
                window_end=start + timedelta(minutes=self.window_minutes),
            )
        accumulator.add(event)
        return accumulator

    def get_result(self, accumulator):
        return json.dumps(accumulator.as_dict(), sort_keys=True)

    def merge(self, a, b):
        a.trip_count += b.trip_count
        a.revenue += b.revenue
        a.passenger_count += b.passenger_count
        return a


def build_job(cfg: StreamingConfig, sink_topic: bool = False):
    """Build (but do not execute) the Flink DataStream job."""
    from pyflink.common import Time, WatermarkStrategy
    from pyflink.common.serialization import SimpleStringSchema
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.datastream.connectors.kafka import (
        KafkaOffsetsInitializer,
        KafkaRecordSerializationSchema,
        KafkaSink,
        KafkaSource,
    )
    from pyflink.datastream.functions import AggregateFunction
    from pyflink.datastream.window import TumblingEventTimeWindows

    class DemandAggregate(AggregateFunction, _DemandAggregate):
        pass

    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(30_000)  # ms; offsets commit with checkpoints
    env.set_parallelism(2)

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(cfg.bootstrap_servers)
        .set_topics(cfg.trips_topic)
        .set_group_id(cfg.flink_group_id)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )
    watermark = (
        WatermarkStrategy.for_bounded_out_of_orderness(
            Time.minutes(cfg.allowed_lateness_minutes)
        ).with_timestamp_assigner(lambda event, _ts: int(event.event_dt.timestamp() * 1000))
    )
    stream = env.from_source(source, WatermarkStrategy.no_watermarks(), "taxi-trips-kafka")
    demand = (
        stream.map(parse_event)
        .filter(lambda event: not event.quality_issues())
        .assign_timestamps_and_watermarks(watermark)
        .key_by(lambda event: event.pickup_location_id)
        .window(TumblingEventTimeWindows.of(Time.minutes(cfg.window_minutes)))
        .aggregate(DemandAggregate(window_minutes=cfg.window_minutes))
    )
    if sink_topic:
        sink = (
            KafkaSink.builder()
            .set_bootstrap_servers(cfg.bootstrap_servers)
            .set_record_serializer(
                KafkaRecordSerializationSchema.builder()
                .set_topic(cfg.demand_topic)
                .set_value_serialization_schema(SimpleStringSchema())
                .build()
            )
            .build()
        )
        demand.sink_to(sink)
    else:
        demand.print()
    return env


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sink-topic", action="store_true",
                        help="write demand windows to the demand Kafka topic instead of stdout")
    args = parser.parse_args(argv)
    cfg = StreamingConfig.from_env()
    build_job(cfg, sink_topic=args.sink_topic).execute("nyc-taxi-zone-demand")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
