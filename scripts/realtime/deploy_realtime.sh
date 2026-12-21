#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$(realpath "$0")")/../.."
root=$PWD
c=(sudo docker compose -f "$root/deploy/realtime/compose.yaml")
space() { df -Pk "$root" | awk 'NR==2 {print $4}'; }
(( $(space) >= 8*1024*1024 )) || { echo '[ERROR] Need at least 8 GiB free before build'; exit 1; }
sudo -v
if sudo docker ps --format '{{.Names}}' | grep -qx spark-client; then
    echo '[ERROR] Spark job still running'; exit 1
fi
"${c[@]}" config -q
# Pull/build first. Existing offline containers are untouched if download/build fails.
"${c[@]}" build kafka
"${c[@]}" build jobmanager
(( $(space) >= 5*1024*1024 )) || { echo '[ERROR] Less than 5 GiB left after build; do not start'; exit 1; }
sudo docker stop spark-worker01 spark-worker02 spark-master
"${c[@]}" up -d --no-build kafka jobmanager taskmanager
for i in $(seq 1 60); do
    if [[ $(sudo docker inspect --format '{{.State.Health.Status}}' bike-rt-kafka-1 2>/dev/null || true) == healthy ]]; then break; fi
    sleep 5
done
[[ $(sudo docker inspect --format '{{.State.Health.Status}}' bike-rt-kafka-1) == healthy ]] || { echo '[ERROR] Kafka not healthy'; exit 1; }
for feed in station_information station_status; do
    "${c[@]}" exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
        --create --if-not-exists --topic "bike.rt.ods.$feed.v1" --partitions 2 --replication-factor 1 \
        --config retention.ms=86400000 --config retention.bytes=67108864 --config segment.bytes=8388608
done
ready=0
for i in $(seq 1 60); do
    if curl -fsS --max-time 3 http://127.0.0.1:8081/overview | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["taskmanagers"]>=1 and d["slots-total"]>=2' 2>/dev/null; then ready=1; break; fi
    sleep 3
done
((ready)) || { echo '[ERROR] Flink slots unavailable'; exit 1; }
"${c[@]}" ps
"${c[@]}" exec -T jobmanager /opt/pyflink/bin/python -c 'import pyflink, kafka; print("[CHECK] PyFlink and Kafka imports OK")'
echo '[SUCCESS] RT-A infrastructure ready'
