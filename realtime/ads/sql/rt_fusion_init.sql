CREATE TABLE IF NOT EXISTS bike_dw.rt_history_profile (
 station_id VARCHAR(128) PRIMARY KEY, representative_name VARCHAR(255), median_lat DOUBLE, median_lng DOUBLE,
 observed_days INT NOT NULL, total_departures BIGINT NOT NULL, total_arrivals BIGINT NOT NULL, total_flow BIGINT NOT NULL,
 avg_departures_per_observed_day DOUBLE, flow_level VARCHAR(32), balance_type VARCHAR(32), peak_flow_pattern VARCHAR(64),
 analysis_start DATE NOT NULL, analysis_end DATE NOT NULL, batch_id VARCHAR(32) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
CREATE TABLE IF NOT EXISTS bike_dw.rt_station_history_bridge (station_id VARCHAR(128) PRIMARY KEY, history_station_id VARCHAR(128) NOT NULL UNIQUE, match_method VARCHAR(32) NOT NULL, distance_m DOUBLE NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
