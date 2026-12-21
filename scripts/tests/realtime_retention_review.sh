#!/usr/bin/env bash
# Report only: never delete Kafka/HDFS/MySQL data or change running Flink jobs.
set -Eeuo pipefail
cd "$(dirname "$(realpath "$0")")/../.."
source scripts/common/runtime.sh
sudo -v
printf '\n=== Host physical free space ===\n'; df -hT /
printf '\n=== Broker topic configuration (effective overrides) ===\n'
for topic in bike.rt.ods.station_information.v1 bike.rt.ods.station_status.v1 bike.rt.dwd.station_status.v1 bike.rt.dq.reject.v1; do
    "${rt_compose[@]}" exec -T kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka:9092 --entity-type topics --entity-name "$topic" --describe --all
 done
printf '\n=== Broker consumer group offsets (not a substitute for Flink checkpoint offsets) ===\n'
"${rt_compose[@]}" exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --all-groups --describe
printf '\n=== HDFS real-time storage, including replicas ===\n'
sudo docker exec hadoop01 hdfs dfs -du -h /bike-dw/realtime
printf '\n=== MySQL row counts and time coverage ===\n'
sudo mysql -NB -e 'SELECT COUNT(*),MIN(event_ms),MAX(event_ms) FROM bike_dw.rt_station_latest; SELECT COUNT(*),MIN(window_start),MAX(window_end) FROM bike_dw.rt_region_5m; SELECT COUNT(*),MIN(window_start),MAX(window_end) FROM bike_dw.rt_region_15m;'
printf '\n=== Flink completed checkpoints ===\n'
for name in bike-rt-b-clean-v1 bike-rt-b-aggregate-v1; do
    jid=$(rt_job_id "$name")
    curl -fsS --max-time 10 "$RT_API/jobs/$jid/checkpoints" | python3 -c 'import json,sys; d=json.load(sys.stdin); print(sys.argv[1],d["counts"],d["latest"]["completed"]["external_path"])' "$name"
done
printf '\n[SUCCESS] Read-only retention evidence collected; no data removed\n'
