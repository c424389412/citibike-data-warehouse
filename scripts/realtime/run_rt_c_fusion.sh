#!/usr/bin/env bash
set -euo pipefail
# Historical regression only; use publish_history_version.sh for normal version switching.
if [[ ${1:-} != --legacy-feb-replay || $# -ne 1 ]]; then
    echo '[STOP] Historical February-only script. Use publish_history_version.sh BATCH --check-only or --apply.' >&2
    exit 2
fi
cd "$(dirname "$(realpath "$0")")/../.."
trap 'echo "[ERROR] RT-C4/C5 failed at line $LINENO" >&2' ERR
sudo -v
ROOT=$PWD
RUN="$ROOT/logs/rt_c_fusion/$(date +%Y%m%d_%H%M%S)"
mkdir -p "$RUN"
if sudo docker ps --format '{{.Names}}' | grep '^bike-rt-producer-run-'; then echo '[STOP] Producer still running'; exit 1; fi
bash scripts/verify_rt_b.sh
sudo docker exec hadoop01 hdfs dfs -cat /bike-dw/warehouse/_incremental/completed_batches/b202502.json > "$RUN/offline_manifest.json"
python3 - "$RUN/offline_manifest.json" <<'PY'
import json,sys
m=json.load(open(sys.argv[1])); assert m['snapshot']=='b202502'; assert m['snapshot_tables']['bike_dw.ads_station_profile_b202502']>0
PY
# A bounded local Spark reader, no Spark worker restart and no Hive writes.
sudo docker run --rm --name bike-rt-c-history-export --hostname spark-client \
 --network bike-dw_bike-dw-net --network hive-test-net --cpus 1 --memory 2g \
 --mount type=bind,source=/usr/share/zoneinfo,target=/usr/share/zoneinfo,readonly \
 --mount "type=bind,source=$ROOT/src,target=/app/src,readonly" \
 --mount "type=bind,source=$ROOT/deploy/spark/conf/spark-defaults.conf,target=/opt/spark/conf/spark-defaults.conf,readonly" \
 --mount "type=bind,source=$ROOT/deploy/spark/hive-client-libs,target=/opt/hive-client-libs,readonly" \
 --mount "type=bind,source=$RUN,target=/out" \
 bike-spark:3.5.8 spark-submit --master 'local[1]' --driver-memory 768m \
 --conf spark.driver.host=127.0.0.1 --conf spark.driver.bindAddress=127.0.0.1 \
 --conf spark.ui.enabled=false --conf spark.sql.session.timeZone=America/New_York \
 /app/src/ads/rt_c_export_profile.py b202502
sudo mysql < realtime/sql/rt_fusion.sql
python3 realtime/tests/rt_c_history_load.py "$RUN/history.json" | sudo mysql
sudo mysql -e "SELECT history_match,COUNT(*) AS stations FROM bike_dw.rt_station_fusion GROUP BY history_match; SELECT review_priority,COUNT(*) AS stations FROM bike_dw.rt_station_fusion GROUP BY review_priority; SELECT history_batch,history_start,history_end,COUNT(*) AS historical_matches FROM bike_dw.rt_station_fusion WHERE history_match='MATCHED' GROUP BY history_batch,history_start,history_end;"
read -r hist fused latest matched < <(sudo mysql -NBe "SELECT (SELECT COUNT(*) FROM bike_dw.rt_history_profile),(SELECT COUNT(*) FROM bike_dw.rt_station_fusion),(SELECT COUNT(*) FROM bike_dw.rt_station_latest),(SELECT COUNT(*) FROM bike_dw.rt_station_fusion WHERE history_match='MATCHED')")
expected=$(python3 -c 'import json,sys;print(len(json.load(open(sys.argv[1]))))' "$RUN/history.json")
(( hist==expected && fused==latest && matched>0 ))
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
