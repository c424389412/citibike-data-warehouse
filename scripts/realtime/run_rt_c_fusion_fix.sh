#!/usr/bin/env bash
set -euo pipefail
# Historical regression only; use publish_history_version.sh for normal version switching.
if [[ ${1:-} != --legacy-feb-replay || $# -ne 1 ]]; then
    echo '[STOP] Historical February-only script. Use publish_history_version.sh BATCH --check-only or --apply.' >&2
    exit 2
fi
cd "$(dirname "$(realpath "$0")")/../.."
trap 'echo "[ERROR] fusion fix failed at line $LINENO" >&2' ERR
sudo -v
RUN="$PWD/logs/rt_c_fusion_fix/$(date +%Y%m%d_%H%M%S)"
mkdir -p "$RUN"
if sudo docker ps --format '{{.Names}}' | grep -q '^bike-rt-producer-run-'; then echo '[STOP] Producer still running'; exit 1; fi
bash scripts/verify_rt_b.sh
sudo mysql -NB --raw -e "SELECT JSON_OBJECT('id',station_id,'name',name,'lat',latitude,'lon',longitude) FROM bike_dw.rt_station_latest ORDER BY station_id" > "$RUN/current.jsonl"
sudo mysql -NB --raw -e "SELECT JSON_OBJECT('id',station_id,'name',representative_name,'lat',median_lat,'lon',median_lng) FROM bike_dw.rt_history_profile WHERE batch_id='b202502' ORDER BY station_id" > "$RUN/history.jsonl"
python3 realtime/tests/rt_c_match_bridge.py "$RUN"
sudo mysql < "$RUN/bridge.sql"
sudo mysql < realtime/sql/rt_fusion_bridge.sql
sudo mysql -e "SELECT match_method,COUNT(*) FROM bike_dw.rt_station_history_bridge GROUP BY match_method; SELECT history_match,COUNT(*) FROM bike_dw.rt_station_fusion GROUP BY history_match; SELECT risk,current_risk,COUNT(*) FROM bike_dw.rt_station_fusion GROUP BY risk,current_risk;"
read -r fused latest matched < <(sudo mysql -NBe "SELECT (SELECT COUNT(*) FROM bike_dw.rt_station_fusion),(SELECT COUNT(*) FROM bike_dw.rt_station_latest),(SELECT COUNT(*) FROM bike_dw.rt_station_fusion WHERE history_match='MATCHED')")
(( fused==latest && matched>0 ))
echo '[SUCCESS] Offline/realtime fusion published'
# Capture committed archive files only; hidden in-progress files excluded.
sudo docker exec hadoop01 hdfs dfs -ls -R /bike-dw/realtime/dwd > "$RUN/dwd_listing.txt"
mapfile -t files < <(awk '$1 ~ /^-/ && $NF !~ /\/\./ {print $NF}' "$RUN/dwd_listing.txt")
(( ${#files[@]}>0 ))
sudo docker exec hadoop01 hdfs dfs -cat "${files[@]}" > "$RUN/dwd.jsonl"
# JSON_OBJECT retains nulls and avoids TSV escaping ambiguities.
sudo mysql -NB --raw -e "SELECT JSON_OBJECT('station_id',station_id,'event_id',event_id,'event_ms',event_ms,'bikes',bikes,'docks',docks,'risk',risk,'ratio',ratio,'delta_bikes',delta_bikes,'report_age_s',report_age_s,'active',active,'stale',stale,'metadata_known',metadata_known,'name',name,'region_id',region_id,'capacity',capacity,'latitude',latitude,'longitude',longitude) FROM bike_dw.rt_station_latest ORDER BY station_id" > "$RUN/latest.jsonl"
for m in 5 15; do
 sudo mysql -NB --raw -e "SELECT JSON_OBJECT('window_start',window_start,'window_end',window_end,'region_id',region_id,'samples',samples,'stations',stations,'avg_bikes',avg_bikes,'avg_docks',avg_docks,'empty_samples',empty_samples,'full_samples',full_samples,'stale_samples',stale_samples,'unknown_dimension_samples',unknown_dimension_samples,'net_inventory_change',net_inventory_change,'change_samples',change_samples) FROM bike_dw.rt_region_${m}m ORDER BY window_start,region_id" > "$RUN/window$m.jsonl"
done
python3 realtime/tests/rt_c_reconcile.py "$RUN"
bash scripts/verify_rt_b.sh
sha256sum "$RUN"/*.json* > "$RUN/sha256.txt"
echo "[SUCCESS] RT-C4/C5 fusion and regression passed: $RUN"
