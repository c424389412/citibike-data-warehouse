#!/usr/bin/env bash
# Runtime settings shared by the formal real-time and offline entry points.
# Source from the project root; keep arrays intact when invoking commands.
source "$(dirname "$(realpath "${BASH_SOURCE[0]}")")/../../config/runtime.conf"
RT_API="http://$BIKE_FLINK_HOST:$BIKE_FLINK_PORT"
AIRFLOW_API="http://$BIKE_AIRFLOW_HOST:$BIKE_AIRFLOW_PORT"
RT_MIN_DISK_GIB=$BIKE_RT_MIN_GIB
OFFLINE_MIN_DISK_GIB=$BIKE_OFFLINE_MIN_GIB
rt_compose=(sudo docker compose -f deploy/realtime/compose.yaml -f deploy/realtime/compose.rt-b.yaml)
rt_flink=("${rt_compose[@]}" exec -T jobmanager /opt/flink/bin/flink)
rt_submit_args=(
    -m jobmanager:8081 -d
    -Dexecution.checkpointing.externalized-checkpoint-retention=RETAIN_ON_CANCELLATION
    -Dexecution.checkpointing.storage=filesystem
    -Drestart-strategy.type=fixed-delay
    -Drestart-strategy.fixed-delay.attempts=3
    -Drestart-strategy.fixed-delay.delay=10s
    -pyclientexec /opt/pyflink/bin/python -pyexec /opt/pyflink/bin/python
)
require_disk_gib() {
    local gib=$1 available
    available=$(df -Pk / | awk 'NR==2 {print $4}')
    if (( available < gib*1024*1024 )); then
        echo "[STOP] Less than $gib GiB available; no further writes" >&2
        df -h /
        return 1
    fi
}
rt_job_id() {
    curl -fsS --max-time 10 "$RT_API/jobs/overview" | python3 -c 'import json,sys; a=[j["jid"] for j in json.load(sys.stdin)["jobs"] if j["name"]==sys.argv[1] and j["state"]=="RUNNING"]; assert len(a)==1,a; print(a[0])' "$1"
}
rt_mysql_snapshot() {
    sudo mysql --batch --skip-column-names -e 'SELECT * FROM bike_dw.rt_station_latest ORDER BY station_id; SELECT * FROM bike_dw.rt_region_5m ORDER BY window_start,region_id; SELECT * FROM bike_dw.rt_region_15m ORDER BY window_start,region_id;'
}
