# Interview talking points: Snowflake + dbt extension

Use only after the trial run is executed and counts verified. Until then,
describe it honestly as built locally, execution pending.

- Why Snowflake here: separate storage/compute, warehouse auto-suspend for
  cost, native Parquet COPY, and dbt adapter maturity. DuckDB stays the dev
  target so iteration is free and offline.
- Ingest: internal stage + PUT for trial; COPY INTO matching parquet columns
  by name so TLC monthly schema drift does not break loads. Production answer:
  external stage + storage integration + Snowpipe/scheduled COPY.
- Medallion on Snowflake: bronze raw with load metadata, silver same cleaning
  contract as the PySpark job, gold dbt marts unchanged across adapters.
- Incremental: merge on grain key with 3-day lookback for late data,
  on_schema_change sync, singular grain test. Full-refresh marts stay
  full-refresh because they are small; incremental where it pays.
- Clustering: pickup_date on the daily mart only, because that is the filter
  pattern; clustering has maintenance cost, so not on every table.
- Snapshots: zone dimension SCD2 with check strategy, no updated_at needed.
- Freshness: monthly source, warn 35d / error 45d, loaded_at from the load.
- Cost control: X-Small warehouse, 60s auto-suspend, resource monitor cap,
  query history review. Credits scale with warehouse size and runtime.
- Security: loader/transformer/analyst roles, analyst gold-only, key-pair
  auth for dbt in real work, secrets in env vars only.
- Verification story: bronze/silver counts and gold revenue reconciled
  against the DuckDB run before claiming anything.
- Trade-offs to name unprompted: internal vs external stage, password vs
  key-pair, clustering cost, merge vs delete+insert, snapshot storage growth.
