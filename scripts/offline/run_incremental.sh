#!/usr/bin/env bash
set -Eeuo pipefail
cd "$(dirname "$(realpath "${BASH_SOURCE[0]}")")/../.."
source scripts/common/runtime.sh

if [[ $# -ne 7 ]]; then
    echo 'Usage: bash scripts/run_incremental.sh YYYYMM START END TRAIN_END VALID_END "TARGET_HOUR" --prepared|--ingest' >&2
    exit 2
fi
month=$1; start=$2; end=$3; train_end=$4; valid_end=$5; target=$6; mode=$7
attempt=${INC_ATTEMPT:-a1}
batch=${INC_SNAPSHOT:-b${month}}
[[ $month =~ ^[0-9]{4}(0[1-9]|1[0-2])$ && $attempt =~ ^a[1-9][0-9]*$ && $batch =~ ^b${month}(_[a-z0-9]+)?$ ]] || { echo '[ERROR] Invalid batch identifiers'; exit 2; }
[[ $mode == --prepared || $mode == --ingest ]] || { echo '[ERROR] Invalid input mode'; exit 2; }
PYTHONPATH="$PWD/src${PYTHONPATH:+:$PYTHONPATH}" python3 - "$month" "$start" "$end" "$train_end" "$valid_end" "$target" "$batch" <<'PYBATCH'
import sys
from common.batch_contract import validate
validate(*sys.argv[1:])
PYBATCH
mkdir -p .inc_state
exec 9>.inc_state/pipeline.lock
flock -n 9 || { echo '[ERROR] Another incremental pipeline holds the lock'; exit 1; }
base=.inc_state/$month
physical=$base/$attempt
snapshot=$physical/$batch
mkdir -p "$base/input" "$physical" "$snapshot"
config=$(printf '%s\n' "$month" "$attempt" "$batch" "$start" "$end" "$train_end" "$valid_end" "$target")
if [[ -f $snapshot/config ]]; then
    [[ $(cat "$snapshot/config") == "$config" ]] || { echo '[ERROR] Existing batch configuration differs; use a new snapshot ID'; exit 1; }
else
    printf '%s\n' "$config" > "$snapshot/config"
fi

trap 'echo "[ERROR] Stopped at line $LINENO; inspect latest Spark log. No automatic deletion performed." >&2' ERR
sudo -v
job() { bash scripts/run_spark.sh "$@"; }
hdfs() { sudo docker exec hadoop01 hdfs dfs "$@"; }
# Completed snapshots are immutable; verify their manifest using the read-only entry instead.
if hdfs -test -e "/bike-dw/warehouse/_incremental/completed_batches/$batch.json"; then
    echo '[STOP] Snapshot already completed; use verify_existing rather than replay writes'; exit 1
fi
require_disk_gib "$OFFLINE_MIN_DISK_GIB"
marked=()
for name in ods dimension repair audit hourly_quality; do
    if [[ -f $base/input/$name.done ]]; then marked+=("$name"); fi
done
job check_batch.py --month "$month" --attempt "$attempt" --marked "${marked[@]}"
if [[ $mode == --ingest ]]; then
    archive="/data/raw/citibike/${month}-citibike-tripdata.zip"
    [[ -s $archive ]] || { echo "[STOP] Missing $archive"; exit 1; }
    digest=$(sha256sum "$archive" | cut -d' ' -f1)
    if [[ -f $base/input/sha256 ]]; then
        [[ $(cat "$base/input/sha256") == "$digest" ]] || { echo '[STOP] Input archive changed'; exit 1; }
    elif compgen -G "$base/input/*.done" >/dev/null; then
        echo '[STOP] Legacy input markers have no fingerprint; inspect before adopting'; exit 1
    else
        for path in \
            "/bike-dw/raw/citibike/$month" \
            "/bike-dw/warehouse/_staging/dwd_trip_detail_$month" \
            "/bike-dw/warehouse/_staging/dwd_station_event_$month"; do
            if hdfs -test -e "$path"; then
                echo "[STOP] Untracked existing input/staging: $path; inspect before adopting"; exit 1
            fi
        done
        printf '%s\n' "$digest" > "$base/input/sha256.tmp"
        mv "$base/input/sha256.tmp" "$base/input/sha256"
    fi
fi
step() {
    local dir=$1 name=$2; shift 2
    local marker="$dir/$name.done"
    if [[ -f $marker ]]; then
        case "$name" in
            trip|event|dws|daily|verify|raw) echo "[RECHECK] $name" ;;
            trip_staging|event_staging) echo "[RECHECK] $name" ;;
            *) echo "[SKIP] $name (local completion marker; final manifest validates snapshot)"; return 0 ;;
        esac
    fi
    require_disk_gib "$OFFLINE_MIN_DISK_GIB"
    echo "[RUN] $name"
    "$@"
    date -u +%FT%TZ > "$marker.tmp"
    mv "$marker.tmp" "$marker"
    echo "[DONE] $name"
}
raw_upload() {
    local archive="/data/raw/citibike/${month}-citibike-tripdata.zip"
    [[ -f $archive ]] || { echo "Missing $archive"; return 1; }
    unzip -tq "$archive"
    # Never assume a pre-existing raw directory is complete after an interrupted upload.
    sudo docker run --rm --name bike-raw-uploader --network bike-dw_bike-dw-net --memory 1g --cpus 1 \
      --mount "type=bind,source=$PWD/src,target=/src,readonly" \
      --mount type=bind,source=/data/raw/citibike,target=/raw,readonly \
      bike-hadoop:3.3.6 python3 /src/ods/upload_raw.py --zip "/raw/${month}-citibike-tripdata.zip" --month "$month"
}
stage_trip() {
    local path="/bike-dw/warehouse/_staging/dwd_trip_detail_$month"
    if hdfs -test -e "$path/_SUCCESS"; then
        echo '[SKIP] Existing trip staging; inc_publish will validate it'
    else
        job dwd_trip_detail.py --month "$month"
    fi
}
stage_event() {
    local path="/bike-dw/warehouse/_staging/dwd_station_event_$month"
    if hdfs -test -e "$path/_SUCCESS"; then
        echo '[SKIP] Existing event staging; inc_publish will validate it'
    else
        job dwd_station_event.py --month "$month"
    fi
}
# --prepared is for the current situation: raw/ODS/trip staging already succeeded.
if [[ $mode == --ingest ]]; then
    step "$base/input" raw raw_upload
    step "$base/input" ods job ingest_ods.py --month "$month"
    step "$base/input" trip_staging stage_trip
else
    if [[ ! -f $physical/trip.done ]]; then
        hdfs -test -e "/bike-dw/warehouse/_staging/dwd_trip_detail_$month/_SUCCESS"
    fi
fi
step "$physical" trip job inc_publish.py trip --month "$month" --attempt "$attempt"
step "$base/input" dimension job build_dim_station.py --month "$month"
step "$base/input" repair job dq_station_repair.py --month "$month"
step "$base/input" audit job dq_trip_audit.py --month "$month"
step "$base/input" hourly_quality job dq_station_quality_1h.py --month "$month"
step "$base/input" event_staging stage_event
for layer in event dws daily; do
    step "$physical" "$layer" job inc_publish.py "$layer" --month "$month" --attempt "$attempt"
done
step "$physical" verify job inc_publish.py verify --month "$month" --attempt "$attempt"
for module in platform od profile pressure quality; do
    step "$snapshot" "ads_$module" job inc_ads.py "$module" --batch "$batch" --start "$start" --end "$end"
done
step "$snapshot" features job inc_forecast_features.py --batch "$batch" --start "$start" --end "$end" --train-end "$train_end" --valid-end "$valid_end"
step "$snapshot" train job inc_forecast_train.py --batch "$batch"
step "$snapshot" predict job inc_forecast_predict.py --batch "$batch" --target-hour "$target" --model best
job inc_finalize.py --month "$month" --attempt "$attempt" --batch "$batch" --start "$start" --end "$end" --train-end "$train_end" --valid-end "$valid_end" --target-hour "$target"
df -h /
echo "[SUCCESS] Incremental pipeline completed: $batch"
