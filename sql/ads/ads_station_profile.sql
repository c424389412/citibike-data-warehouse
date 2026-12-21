WITH daily_profile AS (
    SELECT
        station_id,

        COUNT(*) AS observed_days,
        SUM(departures) AS total_departures,
        SUM(arrivals) AS total_arrivals,
        SUM(gross_flow) AS total_flow,
        SUM(net_outflow) AS total_net_outflow,

        SUM(member_departures) AS member_departures,
        SUM(repaired_departures) AS repaired_departures,
        SUM(repaired_arrivals) AS repaired_arrivals,

        AVG(departures) AS avg_departures_per_observed_day,
        STDDEV_POP(departures) AS departure_stddev,

        MAX(departures) AS max_daily_departures,
        MAX(peak_hourly_departures) AS max_hourly_departures,

        SUM(CASE WHEN day_type = 'weekday'
            THEN departures ELSE 0 END) AS weekday_departures,

        SUM(CASE WHEN day_type = 'weekend'
            THEN departures ELSE 0 END) AS weekend_departures,

        COUNT_IF(day_type = 'weekday') AS weekday_observed_days,
        COUNT_IF(day_type = 'weekend') AS weekend_observed_days

    FROM daily_input
    GROUP BY station_id
),

hourly_profile AS (
    SELECT
        station_id,

        SUM(CASE
            WHEN DAYOFWEEK(event_date) NOT IN (1, 7)
                AND HOUR(event_hour) BETWEEN 7 AND 9
            THEN departures ELSE 0
        END) AS morning_departures,

        SUM(CASE
            WHEN DAYOFWEEK(event_date) NOT IN (1, 7)
                AND HOUR(event_hour) BETWEEN 7 AND 9
            THEN net_outflow ELSE 0
        END) AS morning_net_outflow,

        SUM(CASE
            WHEN DAYOFWEEK(event_date) NOT IN (1, 7)
                AND HOUR(event_hour) BETWEEN 16 AND 19
            THEN departures ELSE 0
        END) AS evening_departures,

        SUM(CASE
            WHEN DAYOFWEEK(event_date) NOT IN (1, 7)
                AND HOUR(event_hour) BETWEEN 16 AND 19
            THEN net_outflow ELSE 0
        END) AS evening_net_outflow

    FROM hourly_input
    GROUP BY station_id
),

metrics AS (
    SELECT
        d.*,
        h.morning_departures,
        h.morning_net_outflow,
        h.evening_departures,
        h.evening_net_outflow,

        s.representative_name,
        s.median_lat,
        s.median_lng,

        d.member_departures / NULLIF(d.total_departures, 0)
            AS member_ratio,

        ABS(d.total_net_outflow) / NULLIF(d.total_flow, 0)
            AS imbalance_ratio,

        d.departure_stddev
            / NULLIF(d.avg_departures_per_observed_day, 0)
            AS departure_cv,

        d.weekday_departures / NULLIF(d.weekday_observed_days, 0)
            AS avg_weekday_departures,

        d.weekend_departures / NULLIF(d.weekend_observed_days, 0)
            AS avg_weekend_departures,

        (h.morning_departures + h.evening_departures)
            / NULLIF(d.weekday_departures, 0)
            AS weekday_peak_ratio

    FROM daily_profile d
    INNER JOIN hourly_profile h USING (station_id)
    LEFT JOIN station_input s USING (station_id)
),

ranked AS (
    SELECT
        *,
        PERCENT_RANK() OVER (ORDER BY total_flow)
            AS flow_percentile

    FROM metrics
)

SELECT
    *,

    CASE
        WHEN flow_percentile >= 0.9 THEN 'high_flow'
        WHEN flow_percentile <= 0.2 THEN 'low_flow'
        ELSE 'medium_flow'
    END AS flow_level,

    CASE
        WHEN imbalance_ratio <= 0.05 THEN 'balanced'
        WHEN total_net_outflow > 0 THEN 'net_outflow'
        ELSE 'net_inflow'
    END AS balance_type,

    CASE
        WHEN morning_net_outflow > 0 AND evening_net_outflow < 0
            THEN 'morning_out_evening_in'

        WHEN morning_net_outflow < 0 AND evening_net_outflow > 0
            THEN 'morning_in_evening_out'

        ELSE 'other'
    END AS peak_flow_pattern,

    CASE
        WHEN avg_weekday_departures IS NULL
            OR avg_weekend_departures IS NULL
            THEN 'insufficient_observation'

        WHEN avg_weekend_departures > avg_weekday_departures * 1.2
            THEN 'weekend_dominant'

        WHEN avg_weekday_departures > avg_weekend_departures * 1.2
            THEN 'weekday_dominant'

        ELSE 'similar'
    END AS day_type_preference

FROM ranked