"""Versioned taxi-trip event schema shared by producer, Flink, and Spark.

One schema, three consumers: the Kafka producer serializes it, the Flink job
aggregates it in event time, and the Spark Structured Streaming job runs
data-quality/reconciliation over the same topic. Keeping the contract in pure
Python (no Kafka/Flink/Spark imports) means it is unit-testable offline.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from datetime import datetime, timezone

SCHEMA_VERSION = 1
EVENT_TYPE = "taxi.trip.completed"


def _parse_ts(value: str) -> datetime:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


@dataclass(frozen=True)
class TaxiTripEvent:
    """A completed taxi trip replayed as a stream event.

    ``event_time`` is the pickup timestamp (when demand occurred), which is
    what the Flink windows aggregate on. ``event_id`` is deterministic so
    replays and producer retries deduplicate downstream instead of
    double-counting.
    """

    event_id: str
    event_time: str  # ISO-8601 UTC, pickup time
    dropoff_time: str  # ISO-8601 UTC
    pickup_location_id: int
    dropoff_location_id: int
    passenger_count: int
    payment_type: int
    trip_distance_miles: float
    fare_amount: float
    total_amount: float
    schema_version: int = SCHEMA_VERSION
    event_type: str = EVENT_TYPE

    @property
    def event_dt(self) -> datetime:
        return _parse_ts(self.event_time)

    @property
    def key(self) -> str:
        """Kafka partition key: pickup zone, so a zone's events stay ordered
        on one partition and Flink keyed state stays local to that zone."""
        return str(self.pickup_location_id)

    def to_json(self) -> str:
        return json.dumps(asdict(self), separators=(",", ":"), sort_keys=True)

    @classmethod
    def from_json(cls, payload: str | bytes) -> "TaxiTripEvent":
        if isinstance(payload, bytes):
            payload = payload.decode("utf-8")
        data = json.loads(payload)
        event = cls(**data)
        event.validate()
        return event

    def validate(self) -> None:
        if self.schema_version != SCHEMA_VERSION:
            raise ValueError(f"unsupported schema_version {self.schema_version}")
        if self.event_type != EVENT_TYPE:
            raise ValueError(f"unsupported event_type {self.event_type!r}")
        if not self.event_id:
            raise ValueError("event_id is required")
        # Raises ValueError on malformed timestamps.
        pickup, dropoff = _parse_ts(self.event_time), _parse_ts(self.dropoff_time)
        if dropoff <= pickup:
            raise ValueError("dropoff_time must be after event_time")
        if self.pickup_location_id <= 0 or self.dropoff_location_id <= 0:
            raise ValueError("location ids must be positive")

    def quality_issues(self) -> list[str]:
        """Silver-layer cleaning rules, reused as streaming DQ checks.

        Mirrors ingestion/silver_clean.py so the Spark reconciliation output
        can be compared like-for-like with the batch silver counts.
        """
        issues = []
        if self.fare_amount <= 0 or self.total_amount <= 0:
            issues.append("non_positive_fare")
        if self.trip_distance_miles <= 0:
            issues.append("non_positive_distance")
        duration_min = (_parse_ts(self.dropoff_time) - self.event_dt).total_seconds() / 60
        if duration_min > 1440:
            issues.append("trip_over_24h")
        if self.passenger_count <= 0:
            issues.append("non_positive_passengers")
        if not 1 <= self.payment_type <= 6:
            issues.append("invalid_payment_type")
        return issues


def deterministic_event_id(record: dict) -> str:
    """Stable id from the trip's natural key, so replaying the same
    historical file produces the same ids and consumers can deduplicate."""
    natural_key = "|".join(
        str(record.get(field, ""))
        for field in (
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "PULocationID",
            "DOLocationID",
            "fare_amount",
            "total_amount",
        )
    )
    return hashlib.sha256(natural_key.encode("utf-8")).hexdigest()[:32]


def event_from_tlc_record(record: dict) -> TaxiTripEvent:
    """Map one raw TLC yellow-taxi record (CSV/Parquet row as dict) to an event."""
    pickup = _parse_ts(str(record["tpep_pickup_datetime"]))
    dropoff = _parse_ts(str(record["tpep_dropoff_datetime"]))
    event = TaxiTripEvent(
        event_id=deterministic_event_id(record),
        event_time=pickup.isoformat(),
        dropoff_time=dropoff.isoformat(),
        pickup_location_id=int(record["PULocationID"]),
        dropoff_location_id=int(record["DOLocationID"]),
        passenger_count=int(record.get("passenger_count") or 0),
        payment_type=int(record.get("payment_type") or 0),
        trip_distance_miles=float(record.get("trip_distance") or 0),
        fare_amount=float(record.get("fare_amount") or 0),
        total_amount=float(record.get("total_amount") or 0),
    )
    event.validate()
    return event
