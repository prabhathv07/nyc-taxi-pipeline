-- NYC Taxi on Snowflake: load bronze from stage, build silver with the same
-- seven cleaning rules as ingestion/silver_clean.py.
-- NOTE: TLC parquet timestamps arrive in the stage as epoch MICROseconds
-- (INTEGER variant), so TO_TIMESTAMP_NTZ(value, 6) is required; a direct
-- ::TIMESTAMP_NTZ cast produces year-54-million dates (found on first run).
-- Prereq: PUT yellow_tripdata_2024-01.parquet and -02.parquet into the stage, e.g.
--   PUT file://data/raw/yellow_tripdata_2024-01.parquet @NYC_TAXI.BRONZE.TLC_STAGE AUTO_COMPRESS=FALSE;
--   PUT file://data/raw/yellow_tripdata_2024-02.parquet @NYC_TAXI.BRONZE.TLC_STAGE AUTO_COMPRESS=FALSE;
--   LIST @NYC_TAXI.BRONZE.TLC_STAGE;

USE ROLE NYC_TAXI_LOADER;
USE WAREHOUSE NYC_TAXI_WH;
USE DATABASE NYC_TAXI;

-- COPY INTO bronze, matching parquet columns by name so monthly schema drift
-- (extra/reordered TLC columns) does not break the load. source_month is
-- derived from the staged file name, mirroring bronze_load.py.
COPY INTO BRONZE.YELLOW_TRIPS_RAW (
  VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count,
  trip_distance, RatecodeID, store_and_fwd_flag, PULocationID, DOLocationID,
  payment_type, fare_amount, extra, mta_tax, tip_amount, tolls_amount,
  improvement_surcharge, total_amount, congestion_surcharge, Airport_fee,
  source_month, _source_file
)
FROM (
  SELECT
    $1:VendorID::INTEGER,
    TO_TIMESTAMP_NTZ($1:tpep_pickup_datetime::NUMBER, 6),
    TO_TIMESTAMP_NTZ($1:tpep_dropoff_datetime::NUMBER, 6),
    $1:passenger_count::FLOAT,
    $1:trip_distance::FLOAT,
    $1:RatecodeID::FLOAT,
    $1:store_and_fwd_flag::VARCHAR,
    $1:PULocationID::INTEGER,
    $1:DOLocationID::INTEGER,
    $1:payment_type::INTEGER,
    $1:fare_amount::FLOAT,
    $1:extra::FLOAT,
    $1:mta_tax::FLOAT,
    $1:tip_amount::FLOAT,
    $1:tolls_amount::FLOAT,
    $1:improvement_surcharge::FLOAT,
    $1:total_amount::FLOAT,
    $1:congestion_surcharge::FLOAT,
    $1:Airport_fee::FLOAT,
    REGEXP_SUBSTR(METADATA$FILENAME, '[0-9]{4}-[0-9]{2}'),
    METADATA$FILENAME
  FROM @BRONZE.TLC_STAGE
)
FILE_FORMAT = (FORMAT_NAME = BRONZE.PARQUET_FF)
ON_ERROR = 'ABORT_STATEMENT';

-- Silver: identical cleaning contract to the PySpark job.
-- Rules: positive fare/total, positive distance, non-null ordered timestamps,
-- duration <= 1440 min, passenger_count > 0, payment_type in 1..6.
CREATE OR REPLACE TABLE SILVER.YELLOW_TRIPS AS
SELECT
  VendorID,
  tpep_pickup_datetime,
  tpep_dropoff_datetime,
  passenger_count,
  trip_distance,
  PULocationID,
  DOLocationID,
  payment_type,
  fare_amount,
  tip_amount,
  total_amount,
  source_month,
  DATEDIFF('second', tpep_pickup_datetime, tpep_dropoff_datetime) / 60.0 AS trip_duration_min,
  CURRENT_TIMESTAMP() AS _loaded_at
FROM BRONZE.YELLOW_TRIPS_RAW
WHERE fare_amount > 0
  AND total_amount > 0
  AND trip_distance > 0
  AND tpep_pickup_datetime IS NOT NULL
  AND tpep_dropoff_datetime IS NOT NULL
  AND tpep_dropoff_datetime > tpep_pickup_datetime
  AND DATEDIFF('second', tpep_pickup_datetime, tpep_dropoff_datetime) / 60.0 <= 1440
  AND passenger_count > 0
  AND payment_type BETWEEN 1 AND 6;

-- Verification: expect bronze 5,972,150 and silver 5,443,386 for Jan-Feb 2024,
-- matching the verified DuckDB/PySpark run. Any mismatch stops the claim.
SELECT 'bronze' AS layer, COUNT(*) AS rows_loaded FROM BRONZE.YELLOW_TRIPS_RAW
UNION ALL
SELECT 'silver', COUNT(*) FROM SILVER.YELLOW_TRIPS;

SELECT source_month, COUNT(*) AS trips
FROM SILVER.YELLOW_TRIPS
GROUP BY source_month
ORDER BY source_month;
