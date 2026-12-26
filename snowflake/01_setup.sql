-- NYC Taxi on Snowflake: one-time setup. Run as ACCOUNTADMIN on a trial account.
-- Status: executed on Snowflake trial 2026-12-26.
-- Cost controls: X-Small warehouse, 60s auto-suspend, auto-resume, resource monitor cap.

USE ROLE ACCOUNTADMIN;

-- Roles: loader (ingest), transformer (dbt), analyst (read gold only)
CREATE ROLE IF NOT EXISTS NYC_TAXI_LOADER;
CREATE ROLE IF NOT EXISTS NYC_TAXI_TRANSFORMER;
CREATE ROLE IF NOT EXISTS NYC_TAXI_ANALYST;
GRANT ROLE NYC_TAXI_LOADER TO ROLE SYSADMIN;
GRANT ROLE NYC_TAXI_TRANSFORMER TO ROLE SYSADMIN;
GRANT ROLE NYC_TAXI_ANALYST TO ROLE SYSADMIN;
-- Grant the working roles to your own user (replace the placeholder):
-- GRANT ROLE NYC_TAXI_TRANSFORMER TO USER <your_username>;
-- GRANT ROLE NYC_TAXI_LOADER TO USER <your_username>;

CREATE DATABASE IF NOT EXISTS NYC_TAXI;
CREATE SCHEMA IF NOT EXISTS NYC_TAXI.BRONZE;
CREATE SCHEMA IF NOT EXISTS NYC_TAXI.SILVER;
CREATE SCHEMA IF NOT EXISTS NYC_TAXI.GOLD;
CREATE SCHEMA IF NOT EXISTS NYC_TAXI.SNAPSHOTS;

-- X-Small is enough for ~6M rows. Scale up only if a query proves it needs it;
-- warehouse size multiplies credit burn per second, so start small and measure.
CREATE WAREHOUSE IF NOT EXISTS NYC_TAXI_WH
  WAREHOUSE_SIZE = 'XSMALL'
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE
  COMMENT = 'NYC taxi dbt + load warehouse, cost-capped';

-- Hard monthly credit cap so a trial can never run away.
CREATE RESOURCE MONITOR IF NOT EXISTS NYC_TAXI_RM
  WITH CREDIT_QUOTA = 20
  FREQUENCY = MONTHLY
  START_TIMESTAMP = IMMEDIATELY
  TRIGGERS ON 80 PERCENT DO NOTIFY
           ON 100 PERCENT DO SUSPEND;
ALTER WAREHOUSE NYC_TAXI_WH SET RESOURCE_MONITOR = NYC_TAXI_RM;

-- Parquet file format for TLC monthly files.
CREATE FILE FORMAT IF NOT EXISTS NYC_TAXI.BRONZE.PARQUET_FF
  TYPE = PARQUET
  COMPRESSION = SNAPPY;

-- Internal stage: PUT the TLC parquet files here from SnowSQL / driver.
CREATE STAGE IF NOT EXISTS NYC_TAXI.BRONZE.TLC_STAGE
  FILE_FORMAT = NYC_TAXI.BRONZE.PARQUET_FF
  COMMENT = 'Internal stage for NYC TLC yellow taxi parquet';

-- Bronze: raw TLC schema preserved, plus load metadata. Column names match
-- the staging model source contract (VendorID, tpep_*, PULocationID, ...).
CREATE TABLE IF NOT EXISTS NYC_TAXI.BRONZE.YELLOW_TRIPS_RAW (
  VendorID INTEGER,
  tpep_pickup_datetime TIMESTAMP_NTZ,
  tpep_dropoff_datetime TIMESTAMP_NTZ,
  passenger_count FLOAT,
  trip_distance FLOAT,
  RatecodeID FLOAT,
  store_and_fwd_flag VARCHAR,
  PULocationID INTEGER,
  DOLocationID INTEGER,
  payment_type INTEGER,
  fare_amount FLOAT,
  extra FLOAT,
  mta_tax FLOAT,
  tip_amount FLOAT,
  tolls_amount FLOAT,
  improvement_surcharge FLOAT,
  total_amount FLOAT,
  congestion_surcharge FLOAT,
  Airport_fee FLOAT,
  source_month VARCHAR,
  _source_file VARCHAR,
  _loaded_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Silver: same contract the dbt staging model reads on DuckDB today,
-- so staging/marts run unchanged on both adapters.
CREATE TABLE IF NOT EXISTS NYC_TAXI.SILVER.YELLOW_TRIPS (
  VendorID INTEGER,
  tpep_pickup_datetime TIMESTAMP_NTZ,
  tpep_dropoff_datetime TIMESTAMP_NTZ,
  passenger_count FLOAT,
  trip_distance FLOAT,
  PULocationID INTEGER,
  DOLocationID INTEGER,
  payment_type INTEGER,
  fare_amount FLOAT,
  tip_amount FLOAT,
  total_amount FLOAT,
  source_month VARCHAR,
  trip_duration_min FLOAT,
  _loaded_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Minimal grants
GRANT USAGE ON WAREHOUSE NYC_TAXI_WH TO ROLE NYC_TAXI_LOADER;
GRANT USAGE ON WAREHOUSE NYC_TAXI_WH TO ROLE NYC_TAXI_TRANSFORMER;
GRANT USAGE ON WAREHOUSE NYC_TAXI_WH TO ROLE NYC_TAXI_ANALYST;
GRANT USAGE ON DATABASE NYC_TAXI TO ROLE NYC_TAXI_LOADER;
GRANT USAGE ON DATABASE NYC_TAXI TO ROLE NYC_TAXI_TRANSFORMER;
GRANT USAGE ON DATABASE NYC_TAXI TO ROLE NYC_TAXI_ANALYST;
GRANT ALL ON SCHEMA NYC_TAXI.BRONZE TO ROLE NYC_TAXI_LOADER;
GRANT ALL ON SCHEMA NYC_TAXI.SILVER TO ROLE NYC_TAXI_LOADER;
GRANT ALL ON SCHEMA NYC_TAXI.SILVER TO ROLE NYC_TAXI_TRANSFORMER;
GRANT ALL ON SCHEMA NYC_TAXI.GOLD TO ROLE NYC_TAXI_TRANSFORMER;
GRANT ALL ON SCHEMA NYC_TAXI.SNAPSHOTS TO ROLE NYC_TAXI_TRANSFORMER;
GRANT USAGE ON SCHEMA NYC_TAXI.GOLD TO ROLE NYC_TAXI_ANALYST;
GRANT SELECT ON FUTURE TABLES IN SCHEMA NYC_TAXI.GOLD TO ROLE NYC_TAXI_ANALYST;
GRANT SELECT ON FUTURE VIEWS IN SCHEMA NYC_TAXI.GOLD TO ROLE NYC_TAXI_ANALYST;
