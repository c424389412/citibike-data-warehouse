WITH station_events AS (

    SELECT
        TRIM(start_station_id) AS station_id,
        start_station_name AS station_name,
        start_lat AS lat,
        start_lng AS lng,
        started_at AS event_time

    FROM dq_trip_input

    WHERE NOT start_station_missing

    UNION ALL

    SELECT
        TRIM(end_station_id) AS station_id,
        end_station_name AS station_name,
        end_lat AS lat,
        end_lng AS lng,
        ended_at AS event_time

    FROM dq_trip_input

    WHERE NOT end_station_missing
),

normalized AS (

    SELECT
        *,
        LOWER(
            REGEXP_REPLACE(
                TRIM(station_name),
                '\\s+',
                ' '
            )
        ) AS normalized_name

    FROM station_events

    WHERE station_id IS NOT NULL
      AND station_id <> ''
      AND station_name IS NOT NULL
      AND TRIM(station_name) <> ''
)

SELECT
    station_id,
    normalized_name,

    COUNT(*) AS observation_count,

    COUNT_IF(
        lat IS NOT NULL
        AND lng IS NOT NULL
        AND lat BETWEEN -90 AND 90
        AND lng BETWEEN -180 AND 180
        AND NOT ISNAN(lat)
        AND NOT ISNAN(lng)
    ) AS valid_coordinate_count,

    MIN(event_time) AS first_seen,
    MAX(event_time) AS last_seen

FROM normalized

GROUP BY
    station_id,
    normalized_name