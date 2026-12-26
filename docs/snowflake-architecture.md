# Snowflake extension architecture

Status: **built locally, Snowflake execution pending.** DuckDB flow is the
verified one today (5,972,150 bronze, 5,443,386 silver, 23 dbt tests).
Nothing here claims a Snowflake run until the runbook is executed on a real
account and row counts match.

## Shape

```
TLC parquet (Jan-Feb 2024)
  -> internal stage @NYC_TAXI.BRONZE.TLC_STAGE   (PUT)
  -> COPY INTO BRONZE.YELLOW_TRIPS_RAW          (match by column name)
  -> SILVER.YELLOW_TRIPS                        (same 7 cleaning rules as PySpark)
  -> dbt staging view + gold marts              (same models as DuckDB)
  -> mart_daily_revenue_incremental             (merge + cluster_by pickup_date)
  -> snap_taxi_zones snapshot                   (SCD2 on zone dimension)
```

## Decisions worth defending

- **Same dbt models, two adapters.** Dev target stays DuckDB, prod target is
  Snowflake. Staging/mart SQL was audited for cross-adapter compatibility;
  only date arithmetic and incremental config branch on `target.type`.
- **Silver contract preserved.** Snowflake silver exposes exactly the columns
  the staging model already reads, plus `_loaded_at` for source freshness.
- **Cost first.** X-Small warehouse, 60-second auto-suspend, auto-resume,
  20-credit monthly resource monitor with suspend at 100%. ~6M rows does not
  need a bigger warehouse; scale only on evidence from query history.
- **Roles, not one admin.** Loader owns bronze/silver ingest, transformer
  (dbt) owns gold/snapshots, analyst reads gold only.
- **Incremental with lookback.** Daily mart merges on
  (pickup_date, borough, payment_method) and reprocesses 3 days so late or
  corrected trips restate instead of double-counting. Grain guarded by a
  singular test.
- **Clustering on pickup_date** for the daily mart, matching the dominant
  filter pattern. Clustering costs credits to maintain, so it is applied to
  the one mart that is queried by date, not everywhere.
- **Snapshot the zone dimension** with check strategy, so a borough/zone
  rename historized instead of rewriting past revenue-by-zone.
- **Freshness on the silver source** (warn 35d, error 45d) because TLC data
  is monthly; tighter thresholds would false-alarm.

## Honest limits

- Internal stage + PUT is trial-scale ingest. Production would use an
  external stage on S3/GCS with a storage integration, Snowpipe or scheduled
  COPY, and file-arrival notifications.
- Password auth in the profile example is trial simplicity. Real work:
  key-pair auth for dbt, SSO/MFA for humans.
- No Snowflake execution yet: COPY column matching, merge behavior, cluster
  depth, and credit burn are designed, not measured.
