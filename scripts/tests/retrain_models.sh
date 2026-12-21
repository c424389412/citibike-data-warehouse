#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$(realpath "$0")")/../.."
source scripts/common/runtime.sh
sudo -v
require_disk_gib "$BIKE_RETRAIN_MIN_GIB"
TAG="r$(date +%Y%m%d_%H%M%S)_$$"
RUN="$PWD/logs/final_retrain/$TAG"
mkdir -p "$RUN" logs/airflow_ops
exec 9>logs/airflow_ops/operations.lock
flock -n 9 || { echo '[STOP] Airflow project operation active'; exit 1; }
for version in v1 b202502; do
 require_disk_gib "$BIKE_RETRAIN_MIN_GIB"
 sudo docker run --rm --name bike-final-retrain --hostname spark-client \
  --network bike-dw_bike-dw-net --network hive-test-net --cpus 2 --memory 4g \
  --mount type=bind,source=/usr/share/zoneinfo,target=/usr/share/zoneinfo,readonly \
  --mount "type=bind,source=$PWD/src,target=/app/src,readonly" \
  --mount "type=bind,source=$PWD/deploy/spark/conf/spark-defaults.conf,target=/opt/spark/conf/spark-defaults.conf,readonly" \
  --mount "type=bind,source=$PWD/deploy/spark/hive-client-libs,target=/opt/hive-client-libs,readonly" \
  bike-spark:3.5.8 spark-submit --master 'local[2]' --driver-memory 2304m \
  --conf spark.driver.host=127.0.0.1 --conf spark.driver.bindAddress=127.0.0.1 \
  --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=8 \
  /app/src/experiments/retrain_regression.py "$TAG" "$version" 2>&1 | tee "$RUN/$version.log"
 grep -F "[SUCCESS] Isolated retraining: $version $TAG" "$RUN/$version.log"
done
printf '[SUCCESS] Both historical model versions retrained: %s\n' "$RUN"
