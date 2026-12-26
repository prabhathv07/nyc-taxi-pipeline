# Snowflake execution evidence — 2026-12-26

Trial account: Enterprise edition, AWS us-east-1, key-pair auth.
Account identifiers and key material are intentionally not published.
No payment method. Published on branch feature/snowflake-dbt.

## Load
- PUT Jan parquet 49,961,641 bytes UPLOADED; Feb 50,349,284 bytes UPLOADED.
- COPY INTO bronze: Jan 2,964,624 + Feb 3,007,526 = **5,972,150** exactly.
- Silver (7 cleaning rules): **5,443,386** exactly
  (source_month 2024-01: 2,723,739; 2024-02: 2,719,647).
  Removed 528,764 rows (8.85%).
- Silver revenue SUM(total_amount) = **$149,135,136.96**.

## Bug found and fixed on first run
TLC parquet timestamps arrive in the stage as epoch **microseconds**
(INTEGER variant). Direct `::TIMESTAMP_NTZ` cast produced year-54-million
dates and silver filtered to 0. Fix in `snowflake/02_load_and_silver.sql`:
`TO_TIMESTAMP_NTZ($1:tpep_pickup_datetime::NUMBER, 6)` (same for dropoff),
then reset reload. Bronze/silver then reconciled exactly.

## dbt prod (dbt-core 1.11.11, dbt-snowflake 1.11.6, role NYC_TAXI_TRANSFORMER)
- `dbt debug --target prod`: connection OK.
- `dbt seed`: taxi_zone_lookup INSERT 265, PASS=1.
- `dbt build` #1: **PASS=39 WARN=0 ERROR=0** (7 models, 1 seed,
  1 snapshot, 30 data tests).
- `dbt snapshot`: PASS=1, snap_taxi_zones 265 rows, rerun 0 new rows.
- `dbt source freshness`: PASS silver.yellow_trips.
- `dbt build` #2: **PASS=39 WARN=0 ERROR=0**. Incremental mart
  1,405 grain rows before and after, duplicate grain 0,
  merge reprocessed 72 rows (3-day lookback).

## Gold reconciliation
- mart_trips_agg (pickup in Jan-Feb 2024 window):
  5,443,368 trips, $149,134,649.76.
- mart_daily_revenue_incremental (all silver rows):
  5,443,386 trips, $149,135,136.96.
- Difference: 18 trips / $487.20 with pickup outside the Jan-Feb window
  (incremental pickup_date range 2002-12-31 to 2024-03-01).
  Earlier runbook figure $149,134,939 was incorrect; exact figures above.

## Cost controls / credits
- Warehouse NYC_TAXI_WH created XSMALL, AUTO_SUSPEND=60, AUTO_RESUME=TRUE.
  SHOW WAREHOUSES reports ADAPTIVE / Small on this trial account.
- Resource monitor NYC_TAXI_RM: quota 20 credits/month,
  used **0.04**, remaining 19.96 after full run.
- ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY lagged at check time
  (only cloud-services rows visible); resource monitor is the
  authoritative used-credit figure above.
- Roles: NYC_TAXI_LOADER (bronze/silver load), NYC_TAXI_TRANSFORMER (dbt
  silver/gold/snapshots), NYC_TAXI_ANALYST (gold read-only).

## Not done
- Resume/portfolio/LinkedIn claim updates are handled separately.
- Screenshots in Snowsight still to capture for portfolio evidence.
