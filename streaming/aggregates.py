"""Pure-Python event-time aggregation: the logic the Flink job implements.

Flink provides the distributed runtime (Kafka source, watermarks, keyed
state, timers); the window/watermark/late-data semantics live here so they
can be tested offline in milliseconds and reused by the local smoke run.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from .schema import TaxiTripEvent


@dataclass
class ZoneWindowAggregate:
    pickup_location_id: int
    window_start: datetime
    window_end: datetime
    trip_count: int = 0
    revenue: float = 0.0
    passenger_count: int = 0

    def add(self, event: TaxiTripEvent) -> None:
        self.trip_count += 1
        self.revenue += event.total_amount
        self.passenger_count += event.passenger_count

    def as_dict(self) -> dict:
        return {
            "pickup_location_id": self.pickup_location_id,
            "window_start": self.window_start.isoformat(),
            "window_end": self.window_end.isoformat(),
            "trip_count": self.trip_count,
            "revenue": round(self.revenue, 2),
            "passenger_count": self.passenger_count,
        }


@dataclass
class WindowedDemandAggregator:
    """Tumbling event-time windows with a bounded-out-of-orderness watermark.

    Watermark = max event time seen - allowed lateness. An event arriving
    with event_time <= watermark is late: it is counted in ``late_dropped``
    and excluded, matching Flink's default late-data handling when no
    allowed-lateness side output is configured. Duplicate event_ids are
    dropped so producer retries/replays do not double-count demand.
    """

    window_minutes: int = 15
    allowed_lateness_minutes: int = 5
    _windows: dict[tuple[int, datetime], ZoneWindowAggregate] = field(default_factory=dict)
    _seen_ids: set[str] = field(default_factory=set)
    _max_event_time: datetime | None = None
    late_dropped: int = 0
    duplicates_dropped: int = 0
    quality_dropped: int = 0

    @property
    def watermark(self) -> datetime | None:
        if self._max_event_time is None:
            return None
        return self._max_event_time - timedelta(minutes=self.allowed_lateness_minutes)

    def _window_start(self, dt: datetime) -> datetime:
        epoch_minutes = int(dt.timestamp()) // 60
        start_minutes = epoch_minutes - (epoch_minutes % self.window_minutes)
        return datetime.fromtimestamp(start_minutes * 60, tz=timezone.utc)

    def add(self, event: TaxiTripEvent) -> bool:
        """Add one event. Returns False if dropped as late or duplicate."""
        if event.event_id in self._seen_ids:
            self.duplicates_dropped += 1
            return False
        if event.quality_issues():
            # Demand/revenue windows only count trips passing the silver
            # rules; flagged events are the Spark reconciliation job's job.
            self.quality_dropped += 1
            return False
        watermark = self.watermark
        if watermark is not None and event.event_dt <= watermark:
            self.late_dropped += 1
            return False
        self._seen_ids.add(event.event_id)
        if self._max_event_time is None or event.event_dt > self._max_event_time:
            self._max_event_time = event.event_dt
        start = self._window_start(event.event_dt)
        key = (event.pickup_location_id, start)
        aggregate = self._windows.get(key)
        if aggregate is None:
            aggregate = ZoneWindowAggregate(
                pickup_location_id=event.pickup_location_id,
                window_start=start,
                window_end=start + timedelta(minutes=self.window_minutes),
            )
            self._windows[key] = aggregate
        aggregate.add(event)
        return True

    def results(self) -> list[dict]:
        return [
            agg.as_dict()
            for _, agg in sorted(
                self._windows.items(), key=lambda item: (item[0][1], item[0][0])
            )
        ]


def reconciliation_summary(events: list[TaxiTripEvent]) -> dict:
    """Pure-Python mirror of the Spark DQ/reconciliation job's output grain:
    per pickup-zone counts of total / clean / flagged events and revenue,
    after deduplication by event_id. Used by tests and the offline smoke run;
    the Spark job computes the same summary as a micro-batch stream.
    """
    seen: set[str] = set()
    zones: dict[int, dict] = defaultdict(
        lambda: {"total": 0, "clean": 0, "flagged": 0, "clean_revenue": 0.0, "issues": defaultdict(int)}
    )
    duplicates = 0
    for event in events:
        if event.event_id in seen:
            duplicates += 1
            continue
        seen.add(event.event_id)
        zone = zones[event.pickup_location_id]
        zone["total"] += 1
        issues = event.quality_issues()
        if issues:
            zone["flagged"] += 1
            for issue in issues:
                zone["issues"][issue] += 1
        else:
            zone["clean"] += 1
            zone["clean_revenue"] += event.total_amount
    return {
        "duplicates_dropped": duplicates,
        "zones": {
            zone_id: {**stats, "clean_revenue": round(stats["clean_revenue"], 2),
                      "issues": dict(stats["issues"])}
            for zone_id, stats in sorted(zones.items())
        },
    }
