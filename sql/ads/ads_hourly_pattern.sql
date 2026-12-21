WITH platform_hourly AS (
    SELECT
        event_date,
        HOUR(event_hour) AS hour_of_day,

        SUM(departures) AS departures,
        SUM(arrivals) AS arrivals,
        SUM(member_departures) AS member_departures,
        SUM(casual_departures) AS casual_departures,

        COUNT(*) AS active_stations

    FROM hourly_input
    GROUP BY event_date, HOUR(event_hour)
),

classified AS (
    SELECT
        *,
        CASE WHEN DAYOFWEEK(event_date) IN (1, 7)
            THEN 'weekend'
            ELSE 'weekday'
        END AS day_type

    FROM platform_hourly
)

SELECT
    day_type,
    hour_of_day,

    COUNT(*) AS observed_days,

    SUM(departures) AS total_departures,
    SUM(arrivals) AS total_arrivals,

    AVG(departures) AS avg_departures,
    AVG(arrivals) AS avg_arrivals,
    AVG(member_departures) AS avg_member_departures,
    AVG(casual_departures) AS avg_casual_departures,

    AVG(departures - arrivals) AS avg_net_outflow,
    AVG(active_stations) AS avg_active_stations,

    STDDEV_POP(departures) AS departure_stddev,
    MAX(departures) AS max_departures

FROM classified
GROUP BY day_type, hour_of_day