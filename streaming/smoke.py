"""Offline smoke run: no Kafka, Flink, or Spark required.

Feeds the sample fixture (which contains a duplicate, a late event, and an
invalid fare) through the same aggregation/DQ logic the Flink and Spark jobs
implement, and prints both outputs. This verifies semantics locally; it is
not a throughput or latency measurement.
"""
from __future__ import annotations

import json
from pathlib import Path

from .aggregates import WindowedDemandAggregator, reconciliation_summary
from .config import StreamingConfig
from .producer import load_events

FIXTURE = Path(__file__).with_name("sample_events.jsonl")


def run(path: Path = FIXTURE) -> dict:
    cfg = StreamingConfig.from_env()
    events = load_events(path)
    aggregator = WindowedDemandAggregator(
        window_minutes=cfg.window_minutes,
        allowed_lateness_minutes=cfg.allowed_lateness_minutes,
    )
    for event in events:  # arrival order, as Kafka would deliver them
        aggregator.add(event)
    return {
        "events_in": len(events),
        "flink_demand_windows": aggregator.results(),
        "late_dropped": aggregator.late_dropped,
        "duplicates_dropped": aggregator.duplicates_dropped,
        "quality_dropped": aggregator.quality_dropped,
        "spark_reconciliation": reconciliation_summary(events),
    }


def main() -> int:
    print(json.dumps(run(), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
