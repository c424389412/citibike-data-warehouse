#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$(realpath "$0")")/../.."
c=(sudo docker compose -f "$PWD/deploy/realtime/compose.yaml")
sudo -v
"${c[@]}" run --rm --no-deps producer --rounds 1
"${c[@]}" exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe
"${c[@]}" exec -T jobmanager /opt/flink/bin/flink run -m jobmanager:8081 -py /app/realtime/tests/kafka_flink_smoke.py -pyclientexec /opt/pyflink/bin/python -pyexec /opt/pyflink/bin/python
 df -h /
echo '[SUCCESS] RT-A end-to-end verification completed'
