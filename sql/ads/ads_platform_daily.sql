WITH orders AS (
    SELECT
        TO_DATE(started_at) AS event_date,
        COUNT(*) AS total_orders,
        COUNT_IF(member_casual = 'member') AS member_orders,
        COUNT_IF(member_casual = 'casual') AS casual_orders,
        COUNT_IF(rideable_type = 'classic_bike') AS classic_orders,
        COUNT_IF(rideable_type = 'electric_bike') AS electric_orders,
        COUNT_IF(duration_anomaly_flag) AS anomaly_orders,

        AVG(
            CASE WHEN NOT duration_anomaly_flag
                THEN duration_seconds / 60.0
            END
        ) AS avg_normal_duration_min

    FROM trip_input
    GROUP BY TO_DATE(started_at)
),

flow AS (
    SELECT
        event_date,
        COUNT(*) AS active_stations,
        SUM(departures) AS departures,
        SUM(arrivals) AS arrivals,
        SUM(net_outflow) AS net_outflow,
        SUM(repaired_arrivals) AS repaired_arrivals

    FROM daily_input
    GROUP BY event_date
),

quality AS (
    SELECT
        TO_DATE(event_hour) AS event_date,

        SUM(CASE WHEN event_type = 'departure'
            THEN total_events ELSE 0 END
        ) AS candidate_departures,

        SUM(CASE WHEN event_type = 'arrival'
            THEN total_events ELSE 0 END
        ) AS candidate_arrivals,

        SUM(CASE WHEN event_type = 'departure'
            THEN missing_after ELSE 0 END
        ) AS missing_departures,

        SUM(CASE WHEN event_type = 'arrival'
            THEN missing_after ELSE 0 END
        ) AS missing_arrivals,

        SUM(CASE WHEN event_type = 'arrival'
            THEN repaired_events ELSE 0 END
        ) AS quality_repaired_arrivals

    FROM quality_input
    GROUP BY TO_DATE(event_hour)
),

daily AS (
    SELECT
        o.*,
        f.active_stations,
        f.departures,
        f.arrivals,
        f.net_outflow,
        f.repaired_arrivals,
        q.candidate_departures,
        q.candidate_arrivals,
        q.missing_departures,
        q.missing_arrivals,
        q.quality_repaired_arrivals,

        o.member_orders / NULLIF(o.total_orders, 0)
            AS member_order_ratio,

        q.missing_departures / NULLIF(q.candidate_departures, 0)
            AS departure_missing_rate,

        q.missing_arrivals / NULLIF(q.candidate_arrivals, 0)
            AS arrival_missing_rate

    FROM orders o
    LEFT JOIN flow f USING (event_date)
    LEFT JOIN quality q USING (event_date)
),

trend AS (
    SELECT
        *,
        LAG(total_orders, 1) OVER (
            ORDER BY event_date
        ) AS previous_day_orders

    FROM daily
)

SELECT
    *,
    (total_orders - previous_day_orders)
        / NULLIF(previous_day_orders, 0) AS order_dod_ratio,

    CASE WHEN DAYOFWEEK(event_date) IN (1, 7)
        THEN 'weekend'
        ELSE 'weekday'
    END AS day_type

FROM trend