#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$(realpath "$0")")/../.."
source scripts/common/runtime.sh
sudo -v
[[ $(sha256sum realtime/jobs/rt_clean.py | awk '{print $1}') == 998cb66dcdff5d0371f2394420503e7bf660fe755928f9b9e506a35885721b8a ]] || { echo '[STOP] Original clean source differs or already migrated'; exit 1; }
RUN="logs/optimization_migration/$(date +%Y%m%d_%H%M%S)"
mkdir -p "$RUN"
chmod 700 "$RUN"
trap 'echo "[ERROR] Stopped at line $LINENO. Evidence: $RUN. Do not rerun from earliest or delete state." >&2' ERR
replay=("${rt_compose[@]}" exec -T jobmanager /opt/pyflink/bin/python /app/realtime/tests/rt_replay.py)
if sudo docker ps --format '{{.Names}}' | grep '^bike-rt-producer-run-' ; then echo '[STOP] Producer still running'; exit 1; fi
require_disk_gib "$RT_MIN_DISK_GIB"
clean=$(rt_job_id bike-rt-b-clean-v1)
agg=$(rt_job_id bike-rt-b-aggregate-v1)
curl -fsS "$RT_API/jobs/overview" > "$RUN/jobs_before.json"
for j in "$clean" "$agg"; do
    curl -fsS "$RT_API/jobs/$j/checkpoints" > "$RUN/$j.before.json"
    python3 -c 'import json,sys; x=json.load(open(sys.argv[1]))["latest"]["completed"]; assert x and x["external_path"].startswith("hdfs:")' "$RUN/$j.before.json"
done
rt_mysql_snapshot > "$RUN/mysql_before.tsv"
read -r n lo hi < <(sudo mysql -NBe 'SELECT COUNT(*),MIN(event_ms),MAX(event_ms) FROM bike_dw.rt_station_latest')
[[ "$lo" == "$hi" && "$n" -gt 0 ]]
# Verify exact replay material exists BEFORE stopping any job.
echo '[STEP] Extract the existing real snapshot'
"${replay[@]}" prepare "$hi" "$n" > "$RUN/replay.jsonl"
[[ $(wc -l < "$RUN/replay.jsonl") == "$n" ]]
"${replay[@]}" offsets > "$RUN/dwd_before.json"
root="hdfs://hadoop01:9000/bike-dw/realtime/savepoints/$(basename "$RUN")"
restore_one() {
    local kind=$1 old=$2 path new
    echo "[STEP] Stop $kind with savepoint (without drain)"
    "${rt_flink[@]}" stop -m jobmanager:8081 --savepointPath "$root/$kind" "$old" 2>&1 | tee "$RUN/$kind.stop.log"
    path=$(sed -n 's/.*Savepoint completed\. Path: \(hdfs:[^[:space:]]*\).*/\1/p' "$RUN/$kind.stop.log" | tail -1)
    [[ "$path" == "$root/$kind/"* ]]
    printf '%s\n' "$path" > "$RUN/$kind.savepoint"
    sudo docker exec hadoop01 hdfs dfs -test -e "$path/_metadata"
    python3 - "$old" <<'PY'
import json,sys,time,urllib.request
for _ in range(60):
    with urllib.request.urlopen('http://127.0.0.1:8081/jobs/'+sys.argv[1],timeout=10) as r: j=json.load(r)
    if j['state']=='FINISHED': break
    if j['state'] in ('FAILED','CANCELED'): raise SystemExit(j['state'])
    time.sleep(3)
else: raise SystemExit('Old job not FINISHED')
PY
    echo "[STEP] Restore $kind from $path"
    local args=(-py "/app/realtime/jobs/rt_clean_optimized.py")
    if [[ "$kind" == clean ]]; then args+=(-pyfs /app/realtime/jobs/rt_logic.py); fi
    "${rt_flink[@]}" run "${rt_submit_args[@]}" -s "$path" "${args[@]}" 2>&1 | tee "$RUN/$kind.restore.log"
    new=$(python3 - "$RUN/$kind.restore.log" <<'PY'
import re,sys
s=open(sys.argv[1]).read(); ids=re.findall(r'(?:JobID\s+|\[SUBMITTED\]\s+)([0-9a-f]{32})',s); assert ids,s; assert len(set(ids))==1,ids; print(ids[0])
PY
)
    [[ "$new" != "$old" ]]
    printf '%s\n' "$new" > "$RUN/$kind.new_job_id"
    python3 - "$new" "$path" "$RUN/$kind.restored.json" <<'PY'
import json,sys,time,urllib.request
from pathlib import Path
jid,path,out=sys.argv[1:]; base='http://127.0.0.1:8081/jobs/'+jid
def get(url):
    with urllib.request.urlopen(url,timeout=10) as r:return json.load(r)
for _ in range(90):
    j=get(base); c=get(base+'/checkpoints'); restored=c['latest']['restored']; latest=c['latest']['completed']
    print('[CHECK]',jid,j['state'],'restored=',restored,'latest=',latest and latest['id'],flush=True)
    if j['state'] in ('FAILED','CANCELED','FINISHED'): raise SystemExit('Restored job terminated')
    if j['state']=='RUNNING' and restored and restored.get('is_savepoint') and restored.get('external_path','').rstrip('/')==path.rstrip('/') and latest:
        Path(out).write_text(json.dumps(c,indent=2)); break
    time.sleep(5)
else: raise SystemExit('Savepoint restore not verified')
PY
}
restore_one clean "$clean"
printf '%s\n' "$agg" > "$RUN/aggregate.new_job_id"
rt_mysql_snapshot > "$RUN/mysql_after_restore.tsv"
diff -u "$RUN/mysql_before.tsv" "$RUN/mysql_after_restore.tsv"
echo '[SUCCESS] Optimized clean restored and MySQL snapshot unchanged'
# Ensure replay is the only ODS input and verify the committed source offsets.
if sudo docker ps --format '{{.Names}}' | grep '^bike-rt-producer-run-' ; then echo '[STOP] Producer still running'; exit 1; fi
echo '[STEP] Replay exact ODS snapshot'
"${replay[@]}" replay < "$RUN/replay.jsonl" > "$RUN/replay_receipt.json"
target=$(python3 -c 'import json,sys; print(json.dumps(json.load(open(sys.argv[1]))["target"]))' "$RUN/replay_receipt.json")
"${replay[@]}" consumed "$target" | tee "$RUN/replay_committed.json"
# A post-replay checkpoint of both jobs is required before comparison.
python3 - "$RUN" <<'PY'
import json,sys,time,urllib.request
from pathlib import Path
p=Path(sys.argv[1]); ids=[(p/(k+'.new_job_id')).read_text().strip() for k in ('clean','aggregate')]
def get(j):
    with urllib.request.urlopen('http://127.0.0.1:8081/jobs/'+j+'/checkpoints',timeout=10) as r:return json.load(r)
old={j:get(j)['latest']['completed']['id'] for j in ids}
for _ in range(60):
    c={j:get(j) for j in ids}
    if all(c[j]['latest']['completed']['id']>old[j] for j in ids):
        (p/'checkpoints_after_replay.json').write_text(json.dumps(c,indent=2));break
    time.sleep(5)
else: raise SystemExit('No subsequent checkpoints')
PY
"${replay[@]}" verify "$(cat "$RUN/dwd_before.json")" | tee "$RUN/dwd_replay_check.json"
rt_mysql_snapshot > "$RUN/mysql_after_replay.tsv"
diff -u "$RUN/mysql_before.tsv" "$RUN/mysql_after_replay.tsv"
bash scripts/verify_rt_b.sh
sha256sum "$RUN"/mysql_*.tsv
cp realtime/jobs/rt_clean.py "$RUN/rt_clean.original.py"
cp realtime/jobs/rt_clean_optimized.py realtime/jobs/rt_clean.py
printf '[SUCCESS] Optimized clean migration and duplicate replay passed\n[INFO] Evidence: %s\n' "$RUN"
