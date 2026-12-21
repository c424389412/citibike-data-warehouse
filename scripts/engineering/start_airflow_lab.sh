#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$(realpath "$0")")/../.."
source scripts/common/runtime.sh
ROOT=$PWD; user=$(id -un); group=$(id -gn)
[[ "$ROOT" =~ ^/[a-zA-Z0-9_./-]+$ && "$user" != root && "$user" =~ ^[a-z_][a-z0-9_-]*$ && "$group" =~ ^[a-z_][a-z0-9_-]*$ ]]
test -x "$HOME/venvs/bike-airflow/bin/airflow"
sudo -v
unit=$(mktemp); trap 'rm -f "$unit"' EXIT
cat > "$unit" <<EOF
[Unit]
Description=Citi Bike Airflow single-user lab
After=network-online.target docker.service mysql.service
Wants=network-online.target
[Service]
Type=simple
User=$user
Group=$group
WorkingDirectory=$ROOT
Environment=HOME=$HOME
Environment=PATH=$HOME/venvs/bike-airflow/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
UMask=0077
ExecStart=/bin/bash $ROOT/scripts/af.sh standalone
Restart=on-failure
RestartSec=10
MemoryMax=3G
CPUQuota=200%
TimeoutStopSec=60
[Install]
WantedBy=multi-user.target
EOF
sudo install -o root -g root -m 0644 "$unit" /etc/systemd/system/bike-airflow.service
sudo systemctl daemon-reload
# Start, but do not enable at boot until the project owner chooses to do so.
sudo systemctl start bike-airflow.service
ready=0
for i in $(seq 1 90); do
 if curl -fsS --max-time 3 "$AIRFLOW_API/api/v2/monitor/health" 2>/dev/null | python3 -c 'import json,sys; x=json.load(sys.stdin); assert all(x[k]["status"]=="healthy" for k in ("metadatabase","scheduler","triggerer","dag_processor"))' 2>/dev/null; then ready=1; break; fi
 sleep 2
done
[[ $ready == 1 ]] || { echo '[ERROR] Airflow health check failed; inspect systemctl status and local journal' >&2; exit 1; }
sudo systemctl is-active --quiet bike-airflow.service
ss -ltn | grep -E '127\.0\.0\.1:8082[[:space:]]' || { echo '[ERROR] Local API listener not ready'; exit 1; }
if ss -ltn | grep -Eq '(0\.0\.0\.0:8082|\[::\]:8082|\*:8082)[[:space:]]'; then sudo systemctl stop bike-airflow.service; echo '[STOP] Unexpected public API listener'; exit 1; fi
bash scripts/af.sh dags list
bash scripts/af.sh dags list-import-errors
printf '[SUCCESS] Airflow API listening on 127.0.0.1:8082\n'
