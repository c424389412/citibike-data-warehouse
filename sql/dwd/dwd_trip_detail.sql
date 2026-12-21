WITH parsed AS (
    SELECT
        ride_id,
        rideable_type,

        COALESCE(
            TRY_TO_TIMESTAMP(REGEXP_REPLACE(TRIM(started_at), 'T', ' '), 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX'),
            TRY_TO_TIMESTAMP(REGEXP_REPLACE(TRIM(started_at), 'T', ' '), 'yyyy-MM-dd HH:mm:ssXXX'),
            TRY_TO_TIMESTAMP(REGEXP_REPLACE(TRIM(started_at), 'T', ' '), 'yyyy-MM-dd HH:mm:ss.SSSSSS'),
            TRY_TO_TIMESTAMP(REGEXP_REPLACE(TRIM(started_at), 'T', ' '), 'yyyy-MM-dd HH:mm:ss')
        ) AS started_at,

        COALESCE(
            TRY_TO_TIMESTAMP(REGEXP_REPLACE(TRIM(ended_at), 'T', ' '), 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX'),
            TRY_TO_TIMESTAMP(REGEXP_REPLACE(TRIM(ended_at), 'T', ' '), 'yyyy-MM-dd HH:mm:ssXXX'),
            TRY_TO_TIMESTAMP(REGEXP_REPLACE(TRIM(ended_at), 'T', ' '), 'yyyy-MM-dd HH:mm:ss.SSSSSS'),
            TRY_TO_TIMESTAMP(REGEXP_REPLACE(TRIM(ended_at), 'T', ' '), 'yyyy-MM-dd HH:mm:ss')
        ) AS ended_at,

        start_station_id,
        end_station_id,
        start_station_name,
        end_station_name,

        CAST(start_lat AS DOUBLE) AS start_lat,
        CAST(start_lng AS DOUBLE) AS start_lng,
        CAST(end_lat AS DOUBLE) AS end_lat,
        CAST(end_lng AS DOUBLE) AS end_lng,

        member_casual,
        source_month,
        source_csv

    FROM ods_trip
),

calculated AS (
    SELECT
        *,
        UNIX_TIMESTAMP(ended_at)
        - UNIX_TIMESTAMP(started_at)
        AS duration_seconds
    FROM parsed
)

SELECT
    *,

    CASE
        WHEN start_station_id IS NULL
          OR TRIM(start_station_id) = ''
        THEN TRUE
        ELSE FALSE
    END AS start_station_missing,

    CASE
        WHEN end_station_id IS NULL
          OR TRIM(end_station_id) = ''
        THEN TRUE
        ELSE FALSE
    END AS end_station_missing,

    CASE
        WHEN duration_seconds < 0
          OR duration_seconds > 86400
        THEN TRUE
        ELSE FALSE
    END AS duration_anomaly_flag

FROM calculated