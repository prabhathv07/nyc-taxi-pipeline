"""Offline unit tests for the streaming layer (stdlib unittest, no Kafka /
Flink / Spark installs needed). Run: python -m unittest discover -s tests -v
"""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from streaming.aggregates import WindowedDemandAggregator, reconciliation_summary
from streaming.config import StreamingConfig
from streaming.producer import load_events, producer_config, serialize
from streaming.schema import TaxiTripEvent, deterministic_event_id, event_from_tlc_record
from streaming.smoke import FIXTURE, run as smoke_run

RECORD = {
    "tpep_pickup_datetime": "2024-01-15 08:02:00",
    "tpep_dropoff_datetime": "2024-01-15 08:17:00",
    "PULocationID": 161,
    "DOLocationID": 230,
    "passenger_count": 1,
    "payment_type": 1,
    "trip_distance": 2.1,
    "fare_amount": 12.0,
    "total_amount": 15.30,
}


class SchemaTests(unittest.TestCase):
    def test_tlc_record_maps_to_versioned_event(self):
        event = event_from_tlc_record(RECORD)
        self.assertEqual(event.schema_version, 1)
        self.assertEqual(event.pickup_location_id, 161)
        self.assertEqual(event.key, "161")
        self.assertEqual(event.quality_issues(), [])

    def test_event_id_is_deterministic_for_replays(self):
        self.assertEqual(deterministic_event_id(RECORD), deterministic_event_id(dict(RECORD)))
        changed = {**RECORD, "fare_amount": 13.0}
        self.assertNotEqual(deterministic_event_id(RECORD), deterministic_event_id(changed))

    def test_json_round_trip(self):
        event = event_from_tlc_record(RECORD)
        self.assertEqual(TaxiTripEvent.from_json(event.to_json()), event)

    def test_validation_rejects_bad_version_and_times(self):
        event = event_from_tlc_record(RECORD)
        with self.assertRaises(ValueError):
            TaxiTripEvent.from_json(event.to_json().replace('"schema_version":1', '"schema_version":99'))
        bad = {**RECORD, "tpep_dropoff_datetime": "2024-01-15 07:00:00"}
        with self.assertRaises(ValueError):
            event_from_tlc_record(bad)

    def test_quality_issues_mirror_silver_rules(self):
        event = event_from_tlc_record({**RECORD, "fare_amount": -5.0, "total_amount": -5.0,
                                       "passenger_count": 0, "payment_type": 9})
        self.assertEqual(
            set(event.quality_issues()),
            {"non_positive_fare", "non_positive_passengers", "invalid_payment_type"},
        )


class ProducerTests(unittest.TestCase):
    def test_idempotent_producer_settings(self):
        cfg = producer_config(StreamingConfig())
        self.assertTrue(cfg["enable.idempotence"])
        self.assertEqual(cfg["acks"], "all")
        self.assertLessEqual(cfg["max.in.flight.requests.per.connection"], 5)

    def test_serialize_returns_zone_key_and_json_value(self):
        key, value = serialize(event_from_tlc_record(RECORD))
        self.assertEqual(key, "161")
        self.assertEqual(TaxiTripEvent.from_json(value).pickup_location_id, 161)

    def test_fixture_loads(self):
        self.assertEqual(len(load_events(FIXTURE)), 10)


class ConfigTests(unittest.TestCase):
    def test_defaults_are_valid(self):
        StreamingConfig().validate()

    def test_rejects_shared_consumer_group_and_topic(self):
        with self.assertRaises(ValueError):
            StreamingConfig(flink_group_id="same", spark_group_id="same").validate()
        with self.assertRaises(ValueError):
            StreamingConfig(trips_topic="t", demand_topic="t").validate()
        with self.assertRaises(ValueError):
            StreamingConfig(window_minutes=0).validate()


class AggregationTests(unittest.TestCase):
    def test_windowed_demand_with_late_and_duplicate(self):
        result = smoke_run()
        self.assertEqual(result["events_in"], 10)
        self.assertEqual(result["late_dropped"], 1)
        self.assertEqual(result["duplicates_dropped"], 1)
        windows = {(w["pickup_location_id"], w["window_start"][11:16]): w
                   for w in result["flink_demand_windows"]}
        midtown_0800 = windows[(161, "08:00")]
        self.assertEqual(midtown_0800["trip_count"], 3)
        self.assertEqual(midtown_0800["revenue"], 47.35)
        jfk_0800 = windows[(132, "08:00")]
        self.assertEqual(jfk_0800["trip_count"], 2)
        self.assertEqual(jfk_0800["revenue"], 127.90)

    def test_watermark_advances_with_max_event_time(self):
        agg = WindowedDemandAggregator(window_minutes=15, allowed_lateness_minutes=5)
        agg.add(event_from_tlc_record(RECORD))  # 08:02
        self.assertEqual(agg.watermark.strftime("%H:%M"), "07:57")

    def test_reconciliation_flags_invalid_and_dedupes(self):
        events = load_events(FIXTURE)
        summary = reconciliation_summary(events)
        self.assertEqual(summary["duplicates_dropped"], 1)
        midtown = summary["zones"][161]
        self.assertEqual(midtown["flagged"], 1)
        self.assertEqual(midtown["issues"], {"non_positive_fare": 1})
        # Late event is still reconciled by Spark (audit sees everything);
        # only Flink's watermark drops it from demand windows.
        self.assertEqual(midtown["total"], 6)
        self.assertEqual(midtown["clean"], 5)


if __name__ == "__main__":
    unittest.main()
