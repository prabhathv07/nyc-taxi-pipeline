"""Replay historical TLC trips to Kafka as versioned JSON events.

Delivery semantics, honestly: the idempotent producer (enable.idempotence,
acks=all) prevents duplicates from producer retries within a session, so
publishing is effectively at-least-once end to end; deterministic event_ids
let both consumers deduplicate replays. This is not a claim of exactly-once
processing across the whole pipeline.

confluent-kafka is imported lazily so schema/serialization tests and the
--dry-run path run offline with no Kafka client installed.
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
import time
from pathlib import Path

from .config import StreamingConfig
from .schema import TaxiTripEvent, event_from_tlc_record


def producer_config(cfg: StreamingConfig) -> dict:
    """Idempotent-producer settings (confluent-kafka / librdkafka names)."""
    return {
        "bootstrap.servers": cfg.bootstrap_servers,
        "enable.idempotence": True,
        "acks": "all",
        "retries": 10,
        "max.in.flight.requests.per.connection": 5,  # max allowed with idempotence
        "linger.ms": 20,
        "compression.type": "lz4",
    }


def serialize(event: TaxiTripEvent) -> tuple[str, str]:
    """(key, value) pair for Kafka: key = pickup zone, value = versioned JSON."""
    event.validate()
    return event.key, event.to_json()


def load_events(path: Path) -> list[TaxiTripEvent]:
    """Load events from a .jsonl fixture of TaxiTripEvent JSON, or a .csv of
    raw TLC records (tpep_pickup_datetime, PULocationID, ...)."""
    if path.suffix == ".jsonl":
        return [
            TaxiTripEvent.from_json(line)
            for line in path.read_text().splitlines()
            if line.strip()
        ]
    if path.suffix == ".csv":
        with path.open(newline="") as handle:
            return [event_from_tlc_record(row) for row in csv.DictReader(handle)]
    raise ValueError(f"unsupported input {path}; use .jsonl events or .csv TLC records")


def replay(events: list[TaxiTripEvent], cfg: StreamingConfig, dry_run: bool = False,
           events_per_second: float = 0, sort_by_event_time: bool = False) -> int:
    """Publish events in input (arrival) order by default, so out-of-order
    and late events in a fixture stay out of order and exercise the
    consumers' watermark handling. Returns the number published (or that
    would be published, in dry-run)."""
    ordered = sorted(events, key=lambda e: e.event_dt) if sort_by_event_time else list(events)
    if dry_run:
        for event in ordered:
            key, value = serialize(event)
            print(f"{cfg.trips_topic} key={key} value={value}")
        return len(ordered)

    from confluent_kafka import Producer  # lazy: optional dependency

    producer = Producer(producer_config(cfg))
    failures: list[str] = []

    def on_delivery(err, msg):
        if err is not None:
            failures.append(str(err))

    delay = 1.0 / events_per_second if events_per_second > 0 else 0
    for event in ordered:
        key, value = serialize(event)
        producer.produce(cfg.trips_topic, key=key, value=value, callback=on_delivery)
        producer.poll(0)
        if delay:
            time.sleep(delay)
    producer.flush(30)
    if failures:
        raise RuntimeError(f"{len(failures)} deliveries failed, first: {failures[0]}")
    return len(ordered)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path, help=".jsonl events or .csv TLC records")
    parser.add_argument("--dry-run", action="store_true",
                        help="print serialized records instead of publishing")
    parser.add_argument("--events-per-second", type=float, default=0,
                        help="replay rate limit; 0 = as fast as possible")
    args = parser.parse_args(argv)
    cfg = StreamingConfig.from_env()
    events = load_events(args.input)
    published = replay(events, cfg, dry_run=args.dry_run,
                       events_per_second=args.events_per_second)
    print(f"{'would publish' if args.dry_run else 'published'} {published} events "
          f"to {cfg.trips_topic}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
