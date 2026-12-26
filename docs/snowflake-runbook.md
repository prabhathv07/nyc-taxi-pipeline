# Snowflake trial runbook

Goal: execute the extension once on a real Snowflake trial, verify counts
match the DuckDB run, and capture evidence. Only after this is Snowflake
claimable on a resume.

## Before you start

- Snowflake trial account created by Prabhath himself. Credentials go through
  the secure flow / local env vars only, never in chat, never committed.
- Local TLC parquet files present: `data/raw/yellow_tripdata_2024-01.parquet`
  and `yellow_tripdata_2024-02.parquet`.
- `pip install -r requirements.txt -r requirements-snowflake.txt`

## Steps

1. In Snowsight as ACCOUNTADMIN, run `snowflake/01_setup.sql`.
   Uncomment and run the two GRANT ROLE ... TO USER lines with your username.
2. PUT both parquet files into the stage (SnowSQL or Snowsight stage upload):
   `PUT file://data/raw/yellow_tripdata_2024-01.parquet @NYC_TAXI.BRONZE.TLC_STAGE AUTO_COMPRESS=FALSE;`
   Same for February. Then `LIST @NYC_TAXI.BRONZE.TLC_STAGE;`
3. Run `snowflake/02_load_and_silver.sql`.
   Verify: bronze = 5,972,150, silver = 5,443,386. Mismatch = stop, debug,
   do not claim.
4. Set env vars from `.env.example`, copy `dbt_project/profiles.yml.example`
   to your profiles location, then:
   - `dbt debug --target prod`
   - `dbt seed --target prod`
   - `dbt build --target prod`
   - `dbt snapshot --target prod`
   - `dbt source freshness --target prod`
5. Run `dbt build --target prod` a second time. The incremental mart should
   merge the 3-day lookback with no grain duplicates and stable revenue.
6. Spot-check gold against DuckDB numbers: total revenue $149,134,939,
   Manhattan $111,902,187, credit card $128,257,944.
7. Check cost: Snowsight Admin > Cost Management, and query history for
   warehouse credits. Confirm auto-suspend kicked in.

## Evidence to capture

- Screenshot: bronze/silver verification query output with counts.
- Screenshot: `dbt build --target prod` PASS summary.
- Screenshot: incremental mart row count before/after second build.
- Screenshot: warehouse + resource monitor settings, credit usage.
- Save query IDs for COPY INTO and the merge statement.

## After a verified run

- Update README Snowflake section from pending to executed, with date,
  row counts, dbt test count, and credits used.
- Resume bullet draft (only then): "Extended NYC taxi medallion pipeline to
  Snowflake: staged Parquet COPY INTO bronze (5.97M rows), SQL silver with
  the same 7 cleaning rules (5.44M clean), dbt gold marts with incremental
  merge + clustering, zone-dimension snapshot, source freshness, and
  role-based access with a credit-capped X-Small warehouse."
- Push the branch and open the PR only with Prabhath approval.
