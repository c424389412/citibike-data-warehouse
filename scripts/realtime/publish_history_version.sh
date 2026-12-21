#!/usr/bin/env bash
set -Eeuo pipefail
cd "$(dirname "$(realpath "$0")")/../.."
source scripts/common/runtime.sh
[[ $# -ge 1 && $# -le 2 ]] || { echo 'Usage: publish_history_version.sh bYYYYMM[_suffix] [--check-only|--apply|--apply-latest]'; exit 2; }
batch=$1; mode=${2:---check-only}
[[ $batch =~ ^b[0-9]{4}(0[1-9]|1[0-2])(_[a-z0-9]+)?$ && ${#batch} -le 24 && ( $mode == --apply || $mode == --apply-latest || $mode == --check-only ) ]] || exit 2
require_disk_gib "$RT_MIN_DISK_GIB"
sudo -v
mkdir -p logs/airflow_ops .inc_state
exec 8>logs/airflow_ops/operations.lock
flock -n 8 || { echo '[STOP] Airflow operation active'; exit 1; }
exec 9>.inc_state/pipeline.lock
flock -n 9 || { echo '[STOP] Offline pipeline active'; exit 1; }
if sudo docker ps --format '{{.Names}}' | grep -q '^bike-rt-producer-run-'; then echo '[STOP] Producer active'; exit 1; fi
# Existing tables and bridge view are prerequisites; do not alter schema or drop views.
engines=$(sudo mysql -NBe "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA='bike_dw' AND TABLE_NAME IN ('rt_history_profile','rt_station_history_bridge') AND ENGINE='InnoDB'")
[[ $engines == 2 ]] || { echo '[STOP] Existing InnoDB history/bridge tables required'; exit 1; }
view_ok=$(sudo mysql -NBe "SELECT COUNT(*) FROM information_schema.VIEWS WHERE TABLE_SCHEMA='bike_dw' AND TABLE_NAME='rt_station_fusion' AND VIEW_DEFINITION LIKE '%rt_station_history_bridge%'")
[[ $view_ok == 1 ]] || { echo '[STOP] Existing bridge view required'; exit 1; }
RUN="$PWD/logs/history_version/$(date +%Y%m%d_%H%M%S)_$$"
mkdir -p "$RUN"
sudo docker exec hadoop01 hdfs dfs -cat "/bike-dw/warehouse/_incremental/completed_batches/$batch.json" > "$RUN/offline_manifest.json"
ROOT=$PWD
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
 /app/src/ads/rt_c_export_profile.py "$batch"
sudo mysql -NB --raw -e "SELECT JSON_OBJECT('id',station_id,'name',name,'lat',latitude,'lon',longitude) FROM bike_dw.rt_station_latest ORDER BY station_id" > "$RUN/current.jsonl"
if [[ $mode == --apply-latest ]]; then
    python3 realtime/ads/publish_history_version.py "$RUN" --monotonic
else
    python3 realtime/ads/publish_history_version.py "$RUN"
fi
if [[ $mode == --check-only ]]; then echo "[SUCCESS] History version preview: $RUN"; exit 0; fi
# Back up both prior tables for operator recovery, never drop a production table.
sudo mysqldump --single-transaction --no-create-info --complete-insert --skip-add-locks bike_dw rt_history_profile rt_station_history_bridge > "$RUN/previous_rows.sql"
sudo mysql --batch --skip-force < "$RUN/publish.sql" > "$RUN/publish_receipt.tsv"
read -r n batches matched fused latest < <(sudo mysql -NBe "SELECT (SELECT COUNT(*) FROM bike_dw.rt_history_profile),(SELECT COUNT(DISTINCT batch_id) FROM bike_dw.rt_history_profile),(SELECT COUNT(*) FROM bike_dw.rt_station_fusion WHERE history_match='MATCHED' AND history_batch='$batch'),(SELECT COUNT(*) FROM bike_dw.rt_station_fusion),(SELECT COUNT(*) FROM bike_dw.rt_station_latest)")
expected=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["history_rows"])' "$RUN/match_audit.json")
expected_matches=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["matches"])' "$RUN/match_audit.json")
(( n==expected && batches==1 && matched==expected_matches && fused==latest ))
echo "[SUCCESS] History version published: $batch; evidence: $RUN"
