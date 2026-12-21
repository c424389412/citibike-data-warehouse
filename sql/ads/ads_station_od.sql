WITH endpoints AS (
    SELECT
        source_month,
        ride_id,

        MAX(CASE WHEN event_type = 'DEPARTURE'
            THEN station_id END) AS origin_station_id,

        MAX(CASE WHEN event_type = 'ARRIVAL'
            THEN station_id END) AS destination_station_id,

        MAX(CASE WHEN station_id_source = 'repaired_by_name'
            THEN 1 ELSE 0 END) AS has_repaired_endpoint

    FROM od_event_input
    GROUP BY source_month, ride_id
),

trips AS (
    SELECT
        t.source_month,
        t.ride_id,
        t.started_at,
        t.member_casual,
        t.rideable_type,
        t.duration_seconds,
        t.duration_anomaly_flag,

        e.origin_station_id,
        e.destination_station_id,
        e.has_repaired_endpoint,

        CASE WHEN DAYOFWEEK(t.started_at) IN (1, 7)
            THEN 'weekend'
            ELSE 'weekday'
        END AS day_type

    FROM trip_input t
    INNER JOIN endpoints e
        ON t.source_month = e.source_month
        AND t.ride_id = e.ride_id

    WHERE e.origin_station_id IS NOT NULL
        AND e.destination_station_id IS NOT NULL
),

routes AS (
    SELECT
        origin_station_id,
        destination_station_id,
        day_type,

        COUNT(*) AS trip_count,
        COUNT(DISTINCT TO_DATE(started_at)) AS observed_days,

        COUNT_IF(member_casual = 'member') AS member_trips,
        COUNT_IF(member_casual = 'casual') AS casual_trips,
        COUNT_IF(rideable_type = 'classic_bike') AS classic_trips,
        COUNT_IF(rideable_type = 'electric_bike') AS electric_trips,

        SUM(has_repaired_endpoint) AS repaired_trips,
        COUNT_IF(duration_anomaly_flag) AS anomaly_trips,

        AVG(CASE WHEN NOT duration_anomaly_flag
            THEN duration_seconds / 60.0 END
        ) AS avg_normal_duration_min,

        PERCENTILE_APPROX(
            CASE WHEN NOT duration_anomaly_flag
                THEN duration_seconds / 60.0 END,
            0.5, 1000
        ) AS median_normal_duration_min

    FROM trips
    GROUP BY
        origin_station_id,
        destination_station_id,
        day_type
)

SELECT
    *,
    trip_count / NULLIF(observed_days, 0)
        AS avg_trips_per_observed_day,

    member_trips / NULLIF(trip_count, 0)
        AS member_ratio,

    repaired_trips / NULLIF(trip_count, 0)
        AS repaired_trip_ratio,

    origin_station_id = destination_station_id
        AS is_round_trip

FROM routes