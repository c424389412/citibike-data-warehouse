#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$(realpath "$0")")/../.."
source scripts/common/runtime.sh
require_disk_gib "$BIKE_NEW_MONTH_MIN_GIB"
archive=/data/raw/citibike/202503-citibike-tripdata.zip
[[ -s $archive ]] || { echo "[STOP] Missing official March 2025 archive: $archive"; exit 1; }
unzip -tq "$archive"
require_disk_gib "$BIKE_NEW_MONTH_MIN_GIB"
# Existing offline DAG validates configuration, starts/stops Spark, and takes the operations lock.
run="final_march_$(date +%Y%m%d_%H%M%S)"
conf='{"mode":"ingest","batch":"b202503","month":"202503","start":"2025-01-02","end":"2025-03-30","train_end":"2025-03-15","valid_end":"2025-03-22","target_hour":"2025-03-30 08:00:00"}'
bash scripts/af.sh dags unpause bike_offline_incremental
bash scripts/af.sh dags trigger -r "$run" --conf "$conf" bike_offline_incremental
printf '[SUBMITTED] March incremental DAG: %s\n' "$run"
# Poll the real DAG state; no timeout-driven automatic resubmission.
python3 - "$run" <<'PYMARCH'
import sqlite3,sys,time
from pathlib import Path
p=Path.home()/'.bike-airflow'/'airflow.db'
for _ in range(1440):
    with sqlite3.connect(p.as_uri()+'?mode=ro',uri=True) as c:
        r=c.execute("SELECT state FROM dag_run WHERE dag_id='bike_offline_incremental' AND run_id=?",(sys.argv[1],)).fetchone()
    if r and r[0]=='success': print('[SUCCESS] March incremental DAG passed:',sys.argv[1]);break
    if r and r[0]=='failed': raise RuntimeError('March DAG failed; inspect existing run, do not create a new one')
    time.sleep(20)
else:raise RuntimeError('March DAG still unverified; inspect existing run')
PYMARCH
