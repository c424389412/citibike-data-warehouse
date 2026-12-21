CREATE DATABASE IF NOT EXISTS bike_dw;

CREATE TABLE IF NOT EXISTS bike_dw.ods_trip_raw (
    ride_id STRING,
    rideable_type STRING,
    started_at STRING,
    ended_at STRING,
    start_station_name STRING,
    start_station_id STRING,
    end_station_name STRING,
    end_station_id STRING,
    start_lat STRING,
    start_lng STRING,
    end_lat STRING,
    end_lng STRING,
    member_casual STRING,
    source_csv STRING,
    source_month STRING
)
USING PARQUET
PARTITIONED BY (source_month)
OPTIONS (compression 'snappy');