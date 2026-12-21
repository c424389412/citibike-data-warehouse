WITH hourly_counts AS (

    SELECT
        station_id,
        event_hour,

        COUNT_IF(
            event_type = 'DEPARTURE'
        ) AS departures,

        COUNT_IF(
            event_type = 'ARRIVAL'
        ) AS arrivals,

        COUNT_IF(
            event_type = 'DEPARTURE'
            AND member_casual = 'member'
        ) AS member_departures,

        COUNT_IF(
            event_type = 'DEPARTURE'
            AND member_casual = 'casual'
        ) AS casual_departures,

        COUNT_IF(
            event_type = 'ARRIVAL'
            AND member_casual = 'member'
        ) AS member_arrivals,

        COUNT_IF(
            event_type = 'ARRIVAL'
            AND member_casual = 'casual'
        ) AS casual_arrivals,

        -- 新增：修复端点统计
        COUNT_IF(
            event_type = 'DEPARTURE'
            AND station_id_source = 'repaired_by_name'
        ) AS repaired_departures,

        COUNT_IF(
            event_type = 'ARRIVAL'
            AND station_id_source = 'repaired_by_name'
        ) AS repaired_arrivals,

        -- 新增：异常时长端点统计
        COUNT_IF(
            event_type = 'DEPARTURE'
            AND duration_anomaly_flag
        ) AS anomaly_departures,

        COUNT_IF(
            event_type = 'ARRIVAL'
            AND duration_anomaly_flag
        ) AS anomaly_arrivals

    FROM dwd_station_event

    GROUP BY
        station_id,
        event_hour
)

SELECT
    station_id,
    TO_DATE(event_hour) AS event_date,
    event_hour,

    departures,
    arrivals,

    member_departures,
    casual_departures,
    member_arrivals,
    casual_arrivals,

    departures - arrivals AS net_outflow,

    repaired_departures,
    repaired_arrivals,

    anomaly_departures,
    anomaly_arrivals

FROM hourly_counts