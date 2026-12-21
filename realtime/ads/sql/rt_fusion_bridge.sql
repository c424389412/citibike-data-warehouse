CREATE OR REPLACE VIEW bike_dw.rt_station_fusion AS
SELECT x.*, CASE WHEN x.history_match='MATCHED' AND x.current_risk IN ('EMPTY','FULL','LOW','HIGH') AND x.flow_level='high_flow' THEN 'HIGH_FLOW_PRESSURE'
 WHEN x.current_risk IN ('EMPTY','FULL','LOW','HIGH') THEN 'INVENTORY_PRESSURE'
 WHEN x.current_risk IN ('STALE','STALE_FEED','OFFLINE','NO_USABLE_CAPACITY') THEN 'DATA_OR_SERVICE_REVIEW' ELSE 'NORMAL' END AS review_priority
FROM (
 SELECT s.*, b.history_station_id, b.match_method, b.distance_m, h.batch_id AS history_batch, h.analysis_start AS history_start, h.analysis_end AS history_end,
 h.representative_name AS history_name, h.observed_days AS history_observed_days, h.total_departures AS history_departures,
 h.total_arrivals AS history_arrivals,h.total_flow AS history_total_flow,h.avg_departures_per_observed_day AS history_avg_departures_observed_day,
 h.flow_level,h.balance_type,h.peak_flow_pattern,
 CASE WHEN h.station_id IS NULL THEN 'NO_VERIFIED_HISTORY_MATCH' WHEN s.latitude IS NULL OR s.longitude IS NULL OR h.median_lat IS NULL OR h.median_lng IS NULL THEN 'COORDINATES_MISSING'
 WHEN ST_Distance_Sphere(POINT(s.longitude,s.latitude),POINT(h.median_lng,h.median_lat))>200 THEN 'LOCATION_MISMATCH' ELSE 'MATCHED' END AS history_match
 FROM bike_dw.rt_station_current s LEFT JOIN bike_dw.rt_station_history_bridge b ON s.station_id=b.station_id LEFT JOIN bike_dw.rt_history_profile h ON b.history_station_id=h.station_id
) x;
