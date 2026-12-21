#!/usr/bin/env bash
set -Eeuo pipefail
trap 'rc=$?; printf "[ERROR] shell line=%s rc=%s\n" "$LINENO" "$rc" >&2' ERR
cd "$(dirname "$(realpath "$0")")/../.."
source scripts/common/runtime.sh
sudo -v
require_disk_gib "$BIKE_CAPTURE_MIN_GIB"
RUN="$PWD/logs/final_live_recovery/$(date +%Y%m%d_%H%M%S)_$$"
mkdir -p "$RUN" logs/airflow_ops
exec 9>logs/airflow_ops/operations.lock
flock -n 9 || { echo '[STOP] Airflow project operation active'; exit 1; }
python3 - <<'PYCHECK'
import sqlite3
from pathlib import Path
with sqlite3.connect((Path.home()/'.bike-airflow'/'airflow.db').as_uri()+'?mode=ro',uri=True) as c:
    rows=c.execute("SELECT dag_id,is_paused FROM dag WHERE dag_id IN ('bike_realtime_capture','bike_system_monitor')").fetchall()
    assert len(rows)==2 and all(r[1] for r in rows), 'Pause periodic capture and monitoring first'
    rows=c.execute("SELECT dag_id,run_id FROM dag_run WHERE state IN ('running','queued')").fetchall()
    assert not rows,rows
PYCHECK
if sudo docker ps --format '{{.Names}}' | grep -q '^bike-rt-producer-run-'; then echo '[STOP] Producer already active'; exit 1; fi
bash scripts/verify_rt_b.sh
name="bike-rt-producer-run-final-$$"
producer_pid=''
fault_started=0

producer_running() {
    local pid

    [[ -n "$producer_pid" ]] || return 1

    for pid in $(jobs -pr); do
        if [[ "$pid" == "$producer_pid" ]]; then
            return 0
        fi
    done

    return 1
}
cleanup() {
    rc=$?
    if [[ $fault_started == 1 ]]; then sudo docker start bike-rt-taskmanager-1 >/dev/null || true; fi
    if [[ -n $producer_pid ]]; then
        sudo docker stop "$name" >/dev/null 2>&1 || true
        wait "$producer_pid" || true
    fi
    if [[ $rc != 0 ]]; then echo "[ERROR] Live recovery test stopped; evidence: $RUN. Do not reset Kafka offsets or delete state." >&2; fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
mysql_ro=(/usr/bin/mysql --defaults-extra-file="$HOME/.bike-airflow/mysql.cnf" -NB)
base_ms=$("${mysql_ro[@]}" -e 'SELECT MAX(event_ms) FROM bike_dw.rt_station_latest')
clean=$(rt_job_id bike-rt-b-clean-v1)
agg=$(rt_job_id bike-rt-b-aggregate-v1)
for jid in "$clean" "$agg"; do curl -fsS "$RT_API/jobs/$jid/checkpoints" > "$RUN/$jid.before.json"; done
audit=("${rt_compose[@]}" exec -T jobmanager /opt/pyflink/bin/python /app/realtime/tests/continuous_kafka_audit.py)
"${audit[@]}" start > "$RUN/offsets_before.json"
echo "[CHECK] Baseline event_ms: $base_ms"

if [[ ! "$base_ms" =~ ^[0-9]+$ ]]; then
    echo '[STOP] Invalid MySQL baseline' >&2
    exit 1
fi

: > "$RUN/capture.log"

echo '[STEP] Start four bounded live GBFS capture rounds'

"${rt_compose[@]}" run --rm --no-deps -T \
    --name "$name" producer \
    --rounds 4 --interval 60 \
    </dev/null > "$RUN/capture.log" 2>&1 &

producer_pid=$!

echo "[CHECK] Producer started: PID=$producer_pid"

first='none'
rounds=0

for ((i=0; i<150; i++)); do

    if ! progress=$(awk -v baseline="$base_ms" '
        /station_status records=[0-9]+ feed_updated_at=[0-9]+/ {
            count++
            stamp=$0
            sub(/^.*feed_updated_at=/, "", stamp)
            sub(/[^0-9].*$/, "", stamp)

            if (fresh=="" && stamp*1000>baseline)
                fresh=stamp
        }
        END {
            printf "%s %d\n",
                (fresh=="" ? "none" : fresh), count
        }
    ' "$RUN/capture.log"); then
        echo '[STOP] Cannot read producer progress' >&2
        exit 1
    fi

    read -r first rounds <<< "$progress"

    if ! producer_running; then
        producer_rc=0
        wait "$producer_pid" || producer_rc=$?

        echo "[STOP] Producer finished before injection" >&2
        echo "[DETAIL] rounds=$rounds exit_code=$producer_rc" >&2

        cat "$RUN/capture.log" >&2
        exit 1
    fi

    if (( rounds >= 4 )); then
        echo '[STOP] All capture rounds ended before injection' >&2
        exit 1
    fi

    if [[ "$first" != none ]]; then
        break
    fi

    sleep 2
done

if [[ "$first" == none ]]; then
    echo '[STOP] No fresh snapshot before timeout' >&2
    tail -30 "$RUN/capture.log" >&2
    exit 1
fi

first_ms=$((first*1000))

(( first_ms > base_ms )) || {
    echo '[STOP] First fresh snapshot did not advance'
    exit 1
}

echo "[CHECK] Fresh feed timestamp=$first, captured rounds=$rounds"

echo '[STEP] Inject TaskManager failure while bounded capture remains active'
date -u +%FT%TZ > "$RUN/fault_time.txt"
fault_started=1
sudo docker kill --signal KILL bike-rt-taskmanager-1
sleep 5
sudo docker start bike-rt-taskmanager-1
fault_started=0
python3 - "$RUN" "$clean" "$agg" <<'PYRECOVER'
import json,sys,time,urllib.request
from pathlib import Path
p=Path(sys.argv[1]); ids=sys.argv[2:]
def get(path):
    with urllib.request.urlopen('http://127.0.0.1:8081'+path,timeout=10) as r:return json.load(r)
old={j:json.loads((p/(j+'.before.json')).read_text()) for j in ids}
for _ in range(60):
    try:
        current={j:get('/jobs/'+j+'/checkpoints') for j in ids}
        valid=True
        for j,c in current.items():
            r=c['latest']['restored']; n=c['latest']['completed']; b=old[j]['latest']['restored'] or {}
            valid=valid and get('/jobs/'+j)['state']=='RUNNING' and r and n and r['restore_timestamp']>b.get('restore_timestamp',0) and n['id']>old[j]['latest']['completed']['id'] and n['id']>r['id']
        if valid:
            (p/'recovered.json').write_text(json.dumps(current,indent=2));print('[SUCCESS] Both running job IDs restored state and completed new checkpoints');break
    except Exception as e:print('[RETRY]',type(e).__name__,str(e),flush=True)
    time.sleep(5)
else:raise RuntimeError('Live recovery not confirmed')
PYRECOVER
wait "$producer_pid"
producer_pid=''
cat "$RUN/capture.log"
[[ $(grep -c 'station_status records=' "$RUN/capture.log") == 4 ]]
"${audit[@]}" audit "$(cat "$RUN/offsets_before.json")" "$base_ms" "$first_ms" > "$RUN/kafka_audit.json"
"${mysql_ro[@]}" -e 'SELECT station_id,event_ms,event_id FROM bike_dw.rt_station_latest' > "$RUN/mysql_latest.tsv"
python3 - "$RUN" <<'PYVERIFY'
import json,sys
from pathlib import Path
p=Path(sys.argv[1]); a=json.loads((p/'kafka_audit.json').read_text())
m={sid:(int(t),e) for sid,t,e in (line.split('\t') for line in (p/'mysql_latest.tsv').read_text().splitlines())}
for sid,e in a['latest'].items():
    assert m.get(sid)==(e['event_ms'],e['event_id']),(sid,m.get(sid),e)
print('[CHECK] MySQL accepted latest rows:',len(a.pop('latest')))
print(json.dumps(a,indent=2))
print('[SUCCESS] Live ODS/DWD/DQ accounting and MySQL latest reconciliation passed')
PYVERIFY
bash scripts/verify_rt_b.sh
[[ $(rt_job_id bike-rt-b-clean-v1) == "$clean" && $(rt_job_id bike-rt-b-aggregate-v1) == "$agg" ]]
echo "[SUCCESS] Live-input recovery passed: $RUN"
