WITH cumulative AS (
    SELECT
        station_id,
        event_date,
        event_hour,
        departures,
        arrivals,
        net_outflow,

        SUM(net_outflow) OVER (
            PARTITION BY station_id, event_date
            ORDER BY event_hour
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS cumulative_net_outflow

    FROM hourly_input
),

daily_pressure AS (
    SELECT
        station_id,
        event_date,

        SUM(departures) AS departures,
        SUM(arrivals) AS arrivals,
        SUM(net_outflow) AS net_outflow,

        GREATEST(
            MAX(cumulative_net_outflow), 0
        ) AS max_cumulative_outflow,

        GREATEST(
            -MIN(cumulative_net_outflow), 0
        ) AS max_cumulative_inflow,

        MAX(net_outflow) AS max_hourly_net_outflow,
        MIN(net_outflow) AS min_hourly_net_outflow,

        COUNT_IF(net_outflow > 0) AS outflow_hours,
        COUNT_IF(net_outflow < 0) AS inflow_hours,
        COUNT(*) AS observed_hours,

        SUM(CASE WHEN HOUR(event_hour) BETWEEN 7 AND 9
            THEN net_outflow ELSE 0 END
        ) AS morning_net_outflow,

        SUM(CASE WHEN HOUR(event_hour) BETWEEN 16 AND 19
            THEN net_outflow ELSE 0 END
        ) AS evening_net_outflow

    FROM cumulative
    GROUP BY station_id, event_date
),

metrics AS (
    SELECT
        *,
        departures + arrivals AS gross_flow,

        max_cumulative_outflow + max_cumulative_inflow
            AS flow_swing,

        max_cumulative_outflow / NULLIF(departures + arrivals, 0)
            AS outflow_pressure_ratio,

        max_cumulative_inflow / NULLIF(departures + arrivals, 0)
            AS inflow_pressure_ratio

    FROM daily_pressure
),

scored AS (
    SELECT
        *,

        0.7 * PERCENT_RANK() OVER (
            PARTITION BY event_date
            ORDER BY max_cumulative_outflow
        )
        + 0.3 * PERCENT_RANK() OVER (
            PARTITION BY event_date
            ORDER BY outflow_pressure_ratio
        ) AS replenishment_score,

        0.7 * PERCENT_RANK() OVER (
            PARTITION BY event_date
            ORDER BY max_cumulative_inflow
        )
        + 0.3 * PERCENT_RANK() OVER (
            PARTITION BY event_date
            ORDER BY inflow_pressure_ratio
        ) AS removal_score

    FROM metrics
)

SELECT
    *,

    CASE
        WHEN max_cumulative_outflow >= 10
            AND replenishment_score >= 0.9
            AND max_cumulative_inflow >= 10
            AND removal_score >= 0.9
            THEN 'bidirectional_pressure'

        WHEN max_cumulative_outflow >= 10
            AND replenishment_score >= 0.9
            THEN 'replenishment_candidate'

        WHEN max_cumulative_inflow >= 10
            AND removal_score >= 0.9
            THEN 'removal_candidate'

        ELSE 'normal'
    END AS dispatch_candidate,

    ROW_NUMBER() OVER (
        PARTITION BY event_date
        ORDER BY
            replenishment_score DESC,
            max_cumulative_outflow DESC,
            station_id
    ) AS replenishment_rank,

    ROW_NUMBER() OVER (
        PARTITION BY event_date
        ORDER BY
            removal_score DESC,
            max_cumulative_inflow DESC,
            station_id
    ) AS removal_rank

FROM scored