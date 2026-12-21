WITH endpoints AS (

    SELECT
        ride_id,
        rideable_type,
        member_casual,
        source_month,
        duration_anomaly_flag,

        EXPLODE(
            ARRAY(

                NAMED_STRUCT(
                    'event_type', 'departure',
                    'event_time', started_at,
                    'original_station_id', start_station_id,
                    'station_name', start_station_name,
                    'station_lat', start_lat,
                    'station_lng', start_lng,
                    'original_missing', start_station_missing
                ),

                NAMED_STRUCT(
                    'event_type', 'arrival',
                    'event_time', ended_at,
                    'original_station_id', end_station_id,
                    'station_name', end_station_name,
                    'station_lat', end_lat,
                    'station_lng', end_lng,
                    'original_missing', end_station_missing
                )

            )
        ) AS event

    FROM dwd_trip
),

flattened AS (

    SELECT
        ride_id,
        rideable_type,
        member_casual,
        source_month,
        duration_anomaly_flag,
        event.*

    FROM endpoints
),

governed AS (

    SELECT /*+ BROADCAST(r) */

        e.*,

        CASE
            WHEN e.original_missing
            THEN r.repaired_station_id

            ELSE e.original_station_id
        END AS station_id,

        CASE
            WHEN NOT e.original_missing
            THEN 'original'

            WHEN r.repaired_station_id IS NOT NULL
            THEN 'repaired_by_name'

            ELSE 'unresolved'
        END AS station_id_source,

        r.repair_status,
        r.rule_version AS repair_rule_version

    FROM flattened e

    LEFT JOIN dq_repair r

        ON e.source_month = r.source_month
       AND e.ride_id = r.ride_id
       AND e.event_type = r.event_type
)

SELECT
    ride_id,

    UPPER(event_type) AS event_type,

    event_time,

    TO_DATE(event_time) AS event_date,

    TIMESTAMP_SECONDS(CAST(FLOOR(CAST(event_time AS BIGINT) / 3600) * 3600 AS BIGINT)) AS event_hour,

    station_id,
    station_name,
    station_lat,
    station_lng,
    rideable_type,
    member_casual,
    source_month,

    -- 新增数据质量及血缘字段
    original_station_id,
    original_missing,
    station_id_source,
    repair_status,
    repair_rule_version,
    duration_anomaly_flag

FROM governed

WHERE station_id IS NOT NULL
  AND TRIM(station_id) <> ''
  AND event_time IS NOT NULL