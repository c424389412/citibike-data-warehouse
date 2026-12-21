WITH daily AS (
    SELECT
        station_id,
        event_date,

        SUM(departures) AS departures,
        SUM(arrivals) AS arrivals,
        SUM(net_outflow) AS net_outflow,

        SUM(member_departures) AS member_departures,
        SUM(casual_departures) AS casual_departures,
        SUM(member_arrivals) AS member_arrivals,
        SUM(casual_arrivals) AS casual_arrivals,

        SUM(repaired_departures) AS repaired_departures,
        SUM(repaired_arrivals) AS repaired_arrivals,
        SUM(anomaly_departures) AS anomaly_departures,
        SUM(anomaly_arrivals) AS anomaly_arrivals,

        COUNT(*) AS observed_event_hours,
        MAX(departures) AS peak_hourly_departures,
        MAX(arrivals) AS peak_hourly_arrivals

    FROM dws_station_flow_1h
    GROUP BY station_id, event_date
)

SELECT
    *,
    departures + arrivals AS gross_flow,

    ABS(net_outflow) / NULLIF(departures + arrivals, 0)
        AS imbalance_ratio,

    member_departures / NULLIF(departures, 0)
        AS member_departure_ratio,

    repaired_arrivals / NULLIF(arrivals, 0)
        AS repaired_arrival_ratio,

    CASE WHEN DAYOFWEEK(event_date) IN (1, 7)
        THEN 'weekend'
        ELSE 'weekday'
    END AS day_type

FROM daily