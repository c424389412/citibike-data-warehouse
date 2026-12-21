SELECT
    COUNT(*) AS total_orders,

    -- 单项异常
    COUNT_IF(start_station_missing)
        AS missing_start,

    COUNT_IF(end_station_missing)
        AS missing_end,

    COUNT_IF(duration_anomaly_flag)
        AS duration_anomaly,

    -- 异常订单总数
    COUNT_IF(
        start_station_missing
        OR end_station_missing
        OR duration_anomaly_flag
    ) AS anomaly_orders,

    -- 质量标记的交集
    COUNT_IF(
        start_station_missing
        AND end_station_missing
    ) AS both_stations_missing,

    COUNT_IF(
        start_station_missing
        AND duration_anomaly_flag
    ) AS start_and_duration,

    COUNT_IF(
        end_station_missing
        AND duration_anomaly_flag
    ) AS end_and_duration,

    COUNT_IF(
        start_station_missing
        AND end_station_missing
        AND duration_anomaly_flag
    ) AS all_three_anomalies,

    -- 时长异常进一步分类
    COUNT_IF(duration_seconds < 0)
        AS negative_duration,

    COUNT_IF(duration_seconds > 86400)
        AS over_24h_duration,

    COUNT_IF(duration_seconds = 0)
        AS zero_duration,

    MIN(duration_seconds)
        AS min_duration,

    MAX(duration_seconds)
        AS max_duration

FROM dq_trip_input