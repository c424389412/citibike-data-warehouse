#!/usr/bin/env bash
set -Eeuo pipefail
cd "$(dirname "$(realpath "$0")")/../.."
sudo -v
printf '\n=== Filesystem ===\n'; df -hT /
printf '\n=== Docker storage ===\n'; sudo docker system df
printf '\n=== HDFS top-level paths ===\n'; sudo docker exec hadoop01 hdfs dfs -du -h /bike-dw/
printf '\n=== HDFS regression artifacts ===\n'; sudo docker exec hadoop01 hdfs dfs -du -h /bike-dw/regression || true
printf '\n=== HDFS capacity ===\n'; sudo docker exec hadoop01 hdfs dfsadmin -report
printf '\n=== Project storage ===\n'; du -h --max-depth=1 . | sort -h
printf '\n=== Raw archive sizes ===\n'; du -h --max-depth=1 /data/raw/citibike
printf '\n[SUCCESS] Read-only storage review complete; no cleanup executed\n'
