CREATE TABLE IF NOT EXISTS bike_dw.rt_history_profile (
 station_id VARCHAR(128) PRIMARY KEY, representative_name VARCHAR(255), median_lat DOUBLE, median_lng DOUBLE,
 observed_days INT NOT NULL, total_departures BIGINT NOT NULL, total_arrivals BIGINT NOT NULL, total_flow BIGINT NOT NULL,
 avg_departures_per_observed_day DOUBLE, flow_level VARCHAR(32), balance_type VARCHAR(32), peak_flow_pattern VARCHAR(64),
 analysis_start DATE NOT NULL, analysis_end DATE NOT NULL, batch_id VARCHAR(32) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
CREATE OR REPLACE VIEW bike_dw.rt_station_fusion AS
SELECT x.*, CASE WHEN x.history_match='MATCHED' AND x.current_risk IN ('EMPTY','FULL','LOW','HIGH') AND x.flow_level='high_flow' THEN 'HIGH_FLOW_PRESSURE'
 WHEN x.current_risk IN ('EMPTY','FULL','LOW','HIGH') THEN 'INVENTORY_PRESSURE'
 WHEN x.current_risk IN ('STALE','STALE_FEED','OFFLINE','NO_USABLE_CAPACITY') THEN 'DATA_OR_SERVICE_REVIEW' ELSE 'NORMAL' END AS review_priority
FROM (
 SELECT s.*, h.batch_id AS history_batch, h.analysis_start AS history_start, h.analysis_end AS history_end,
 h.representative_name AS history_name, h.observed_days AS history_observed_days, h.total_departures AS history_departures,
 h.total_arrivals AS history_arrivals,h.total_flow AS history_total_flow,h.avg_departures_per_observed_day AS history_avg_departures_observed_day,
 h.flow_level,h.balance_type,h.peak_flow_pattern,
 CASE WHEN h.station_id IS NULL THEN 'NO_HISTORY_ID' WHEN s.latitude IS NULL OR s.longitude IS NULL OR h.median_lat IS NULL OR h.median_lng IS NULL THEN 'COORDINATES_MISSING'
 WHEN ST_Distance_Sphere(POINT(s.longitude,s.latitude),POINT(h.median_lng,h.median_lat))>200 THEN 'LOCATION_MISMATCH' ELSE 'MATCHED' END AS history_match
 FROM bike_dw.rt_station_current s LEFT JOIN bike_dw.rt_history_profile h ON s.station_id=h.station_id
) x;
