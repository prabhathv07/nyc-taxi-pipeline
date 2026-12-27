# Streaming layer — Kafka replay, Flink demand windows, Spark reconciliation

The batch pipeline (PySpark silver → dbt gold on DuckDB/Snowflake) answers
"what happened in Jan–Feb 2024?" This layer replays the same trips as events
and answers the streaming version of the question: "what is demand by pickup
zone right now, and can we trust the feed?" It complements the medallion
pipeline; it does not replace it, and the executed batch numbers
(5,972,150 bronze / 5,443,386 silver / $149,135,136.96) are unchanged.

## Architecture

```mermaid
flowchart LR
    TLC[Historical TLC trips<br/>CSV / JSONL fixture] --> P[Replay producer<br/>idempotent, key = pickup zone]
    P -->|taxi.trips.v1<br/>versioned JSON events| K[(Apache Kafka)]
    K -->|consumer group<br/>taxi-flink-demand| F[Apache Flink<br/>event-time windows + watermark]
    K -->|consumer group<br/>taxi-spark-reconciliation| S[Spark Structured Streaming<br/>micro-batch DQ + reconciliation]
    F -->|15-min zone demand/revenue| D[(taxi.zone_demand.v1<br/>or stdout)]
    S -->|per-zone clean/flagged counts<br/>+ clean revenue, checkpointed| O[(Parquet output)]
    B[Batch medallion pipeline<br/>PySpark + dbt + Snowflake] -.->|same silver cleaning rules<br/>same reconciliation grain| S
```

One topic, two independent consumer groups. That is the design point:
**Flink** is the event-at-a-time engine — keyed state per pickup zone,
tumbling 15-minute event-time windows, bounded-out-of-orderness watermark
(5 minutes allowed lateness), each window emitted as the watermark passes.
**Spark Structured Streaming** is the micro-batch auditor — it applies the
exact silver-layer cleaning rules to the stream and reconciles total / clean
/ flagged counts and clean revenue per zone and window, checkpointed so a
restart resumes from committed offsets. Low-latency demand and batch-shaped
data-quality audit are different problems; running both over the same events
is how the two are usually combined, not duplication.

## Event contract

`schema.py` is the single source of truth, in pure Python so it is testable
without any streaming install:

- `schema_version: 1`, `event_type: taxi.trip.completed`
- `event_time` = pickup timestamp (when demand occurred); windows use it
- `event_id` = deterministic hash of the trip's natural key, so replaying
  the same file produces the same ids and consumers deduplicate instead of
  double-counting
- Kafka key = `pickup_location_id`, so a zone's events stay ordered on one
  partition and Flink keyed state stays local
- `quality_issues()` mirrors the seven silver cleaning rules from
  `ingestion/silver_clean.py`

## Delivery semantics (honest version)

- Producer: idempotent (`enable.idempotence`, `acks=all`,
  `max.in.flight=5`) — no duplicates from producer retries in a session.
- End to end this is **at-least-once with deduplication**, not exactly-once:
  Flink checkpoints commit Kafka offsets, Spark checkpoints offsets/state,
  and deterministic `event_id`s make replays idempotent at the event grain.
  Exactly-once would need transactional sinks on both sides, which this
  project does not claim.
- Late data: events arriving after the watermark (max event time − 5 min)
  are dropped from Flink demand windows. The Spark reconciliation still
  counts them, because an audit should see everything that arrived.
- This is a local/replay streaming layer over historical data. It is not a
  production streaming deployment and no throughput/latency numbers are
  claimed for it.

## Run it

Offline first — no Kafka, Flink, or Spark needed:

```bash
python -m unittest discover -s tests -v     # 13 tests, pure Python
python -m streaming.smoke                   # fixture through both logics
python -m streaming.producer streaming/sample_events.jsonl --dry-run
```

The sample fixture (10 events) deliberately contains a duplicate, a late
event, and a negative fare. The smoke run reports 4 demand windows,
1 late-dropped, 1 duplicate-dropped, 1 quality-dropped, and the Spark-side
reconciliation (zone 161: 6 total / 5 clean / 1 flagged).

With Kafka (Docker required):

```bash
docker compose -f streaming/docker-compose.yml up -d          # Kafka + topics
pip install -r requirements-streaming.txt
python -m streaming.producer streaming/sample_events.jsonl    # replay fixture
# or replay real TLC records exported to CSV:
python -m streaming.producer trips.csv --events-per-second 1000

docker compose -f streaming/docker-compose.yml --profile flink up -d
python -m streaming.flink_job                # demand windows to stdout
python -m streaming.flink_job --sink-topic   # ...or to taxi.zone_demand.v1

spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  -m streaming.spark_job                     # availableNow: drain + stop
```

Configuration is environment-driven (`KAFKA_BOOTSTRAP_SERVERS`,
`TAXI_TRIPS_TOPIC`, `TAXI_DEMAND_TOPIC`, `TAXI_WINDOW_MINUTES`,
`TAXI_ALLOWED_LATENESS_MINUTES`, `SPARK_CHECKPOINT_DIR`, `SPARK_OUTPUT_DIR`)
and validated in `config.py` before any client starts — including that
Flink and Spark never share a consumer group.

## Files

| File | Role |
|---|---|
| `schema.py` | Versioned event contract + silver-rule DQ checks |
| `producer.py` | Idempotent Kafka replay producer (CSV/JSONL input, dry-run) |
| `aggregates.py` | Pure-Python window/watermark/late-data logic Flink implements; Spark reconciliation mirror |
| `flink_job.py` | PyFlink Kafka source → watermark → keyed tumbling windows → print/Kafka sink |
| `spark_job.py` | Structured Streaming Kafka source → watermark + dedup → DQ/reconciliation Parquet, checkpointed |
| `config.py` | Validated env configuration |
| `smoke.py` + `sample_events.jsonl` | Offline end-to-end semantics check |
| `docker-compose.yml` | Single-node Kafka (KRaft) + topic init; Flink behind a profile |
| `../tests/test_streaming.py` | 13 offline unit tests |

## Limitations / next steps

- JSON events, not Avro/Protobuf with a schema registry; `schema_version`
  is the migration hook.
- Single-broker local Kafka; no replication, ACLs, or Schema Registry.
- Flink sink is print or plain Kafka (at-least-once); a transactional sink
  plus `read_committed` consumers would be the exactly-once upgrade.
- Demand windows could feed the existing dashboard; reconciliation output
  could land in Snowflake next to the batch marts for a stream-vs-batch
  diff. Neither is wired up yet.
