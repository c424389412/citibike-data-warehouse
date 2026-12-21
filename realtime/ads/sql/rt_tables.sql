CREATE TABLE IF NOT EXISTS bike_dw.rt_station_latest (
 station_id VARCHAR(128) PRIMARY KEY, event_id CHAR(64) NOT NULL, event_ms BIGINT NOT NULL,
 bikes INT, docks INT, risk VARCHAR(32), ratio DOUBLE, delta_bikes INT, report_age_s BIGINT,
 active BOOLEAN, stale BOOLEAN, metadata_known BOOLEAN, name VARCHAR(255), region_id VARCHAR(128),
 capacity INT, latitude DOUBLE, longitude DOUBLE, INDEX ix_rt_risk(risk), INDEX ix_rt_event(event_ms)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
CREATE TABLE IF NOT EXISTS bike_dw.rt_region_5m (
 window_start DATETIME(3) NOT NULL, window_end DATETIME(3) NOT NULL, region_id VARCHAR(128) NOT NULL,
 samples BIGINT, stations BIGINT, avg_bikes DOUBLE, avg_docks DOUBLE, empty_samples BIGINT,
 full_samples BIGINT, stale_samples BIGINT, unknown_dimension_samples BIGINT, net_inventory_change BIGINT,
 change_samples BIGINT, PRIMARY KEY(window_start,region_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
CREATE TABLE IF NOT EXISTS bike_dw.rt_region_15m LIKE bike_dw.rt_region_5m;
CREATE OR REPLACE VIEW bike_dw.rt_station_current AS
 SELECT s.*, GREATEST(0, UNIX_TIMESTAMP()-event_ms DIV 1000) AS snapshot_age_seconds,
 CASE WHEN UNIX_TIMESTAMP()-event_ms DIV 1000>300 THEN 'STALE_FEED' ELSE risk END AS current_risk
 FROM bike_dw.rt_station_latest s;
