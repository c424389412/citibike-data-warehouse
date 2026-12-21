WITH station_metrics AS (
    SELECT
        station_id,

        SUM(departures) AS governed_departures,
        SUM(arrivals) AS governed_arrivals,

        SUM(repaired_departures) AS repaired_departures,
        SUM(repaired_arrivals) AS repaired_arrivals,

        SUM(anomaly_departures) AS anomaly_departures,
        SUM(anomaly_arrivals) AS anomaly_arrivals

    FROM hourly_input
    GROUP BY station_id
),

scenarios AS (
    SELECT
        *,

        governed_departures - repaired_departures
            AS original_departures,

        governed_arrivals - repaired_arrivals
            AS original_arrivals,

        governed_departures - anomaly_departures
            AS normal_departures,

        governed_arrivals - anomaly_arrivals
            AS normal_arrivals

    FROM station_metrics
),

flows AS (
    SELECT
        *,

        governed_departures + governed_arrivals
            AS governed_flow,

        original_departures + original_arrivals
            AS original_flow,

        normal_departures + normal_arrivals
            AS normal_flow,

        governed_departures - governed_arrivals
            AS governed_net_outflow,

        original_departures - original_arrivals
            AS original_net_outflow,

        normal_departures - normal_arrivals
            AS normal_net_outflow

    FROM scenarios
),

ranked AS (
    SELECT
        *,

        ROW_NUMBER() OVER (
            ORDER BY governed_flow DESC, station_id
        ) AS governed_rank,

        ROW_NUMBER() OVER (
            ORDER BY original_flow DESC, station_id
        ) AS original_rank,

        ROW_NUMBER() OVER (
            ORDER BY normal_flow DESC, station_id
        ) AS normal_rank

    FROM flows
)

SELECT
    *,

    governed_flow - original_flow
        AS repair_flow_impact,

    governed_flow - normal_flow
        AS anomaly_flow_impact,

    (governed_flow - original_flow) / NULLIF(governed_flow, 0)
        AS repair_impact_ratio,

    (governed_flow - normal_flow) / NULLIF(governed_flow, 0)
        AS anomaly_impact_ratio,

    governed_net_outflow - original_net_outflow
        AS repair_net_outflow_impact,

    governed_net_outflow - normal_net_outflow
        AS anomaly_net_outflow_impact,

    original_rank - governed_rank
        AS repair_rank_change,

    normal_rank - governed_rank
        AS anomaly_rank_change,

    CASE
        WHEN SIGN(governed_net_outflow) <> SIGN(original_net_outflow)
            THEN TRUE ELSE FALSE
    END AS repair_direction_changed,

    CASE
        WHEN SIGN(governed_net_outflow) <> SIGN(normal_net_outflow)
            THEN TRUE ELSE FALSE
    END AS anomaly_direction_changed

FROM ranked