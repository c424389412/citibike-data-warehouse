#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$(realpath "$0")")/../.."

sudo -v

RUN="logs/rt_c_recovery/$(date +%Y%m%d_%H%M%S)"
mkdir -p "$RUN"

echo "[STEP 1] Capture baseline"

python3 - "$RUN" <<'PY'
import json,sys,urllib.request
from pathlib import Path

p=Path(sys.argv[1])
base="http://127.0.0.1:8081"

def get(path):
    with urllib.request.urlopen(base+path,timeout=10) as r:
        return json.load(r)

jobs=get("/jobs/overview")["jobs"]
jobs=[j for j in jobs if j["state"]=="RUNNING"]
assert {j["name"] for j in jobs}=={
    "bike-rt-b-clean-v1",
    "bike-rt-b-aggregate-v1"
},jobs

baseline={}
for j in jobs:
    c=get("/jobs/"+j["jid"]+"/checkpoints")
    latest=c["latest"]["completed"]
    assert latest and latest["external_path"].startswith("hdfs:")
    baseline[j["jid"]]=c
    print("[CHECK]",j["name"],
          "checkpoint=",latest["id"],
          "path=",latest["external_path"])

(p/"jobs_before.json").write_text(json.dumps(jobs,indent=2))
(p/"checkpoints_before.json").write_text(json.dumps(baseline,indent=2))
PY

echo "[STEP 2] Check producer"

if sudo docker ps --format '{{.Names}}' | grep -q '^bike-rt-producer-run-'; then
    echo "[STOP] Producer is still running"
    exit 1
fi

echo "[STEP 3] Capture MySQL baseline"

SQL="SELECT COUNT(*),COUNT(DISTINCT station_id),MIN(event_ms),MAX(event_ms) FROM bike_dw.rt_station_latest;
SELECT COUNT(*),SUM(samples) FROM bike_dw.rt_region_5m;
SELECT COUNT(*),SUM(samples) FROM bike_dw.rt_region_15m;"

sudo mysql -NBe "$SQL" > "$RUN/mysql_before.tsv"
cat "$RUN/mysql_before.tsv"

echo "[STEP 4] Inject TaskManager failure"

date -u > "$RUN/fault_time.txt"

sudo docker kill --signal KILL bike-rt-taskmanager-1

sleep 5

sudo docker start bike-rt-taskmanager-1

echo "[STEP 5] Verify automatic state recovery"

python3 - "$RUN" <<'PY'
import json,sys,time,urllib.request
from pathlib import Path

p=Path(sys.argv[1])
before=json.loads((p/"checkpoints_before.json").read_text())
base="http://127.0.0.1:8081"

def get(path):
    with urllib.request.urlopen(base+path,timeout=10) as r:
        return json.load(r)

deadline=time.monotonic()+300

while time.monotonic()<deadline:
    try:
        jobs={j["jid"]:j for j in get("/jobs/overview")["jobs"]}
        result={}
        ready=True

        for jid,old in before.items():
            j=jobs[jid]
            c=get("/jobs/"+jid+"/checkpoints")
            latest=c["latest"]["completed"]
            restored=c["latest"]["restored"]
            result[jid]=c

            ok=(
                j["state"]=="RUNNING"
                and restored is not None
                and latest is not None
                and latest["id"]>old["latest"]["completed"]["id"]
                and latest["id"]>restored["id"]
            )

            print("[CHECK]",j["name"],j["state"],
                  "restored=",restored,
                  "latest=",latest and latest["id"],
                  flush=True)

            ready=ready and ok

        if ready:
            (p/"checkpoints_after.json").write_text(
                json.dumps(result,indent=2)
            )
            print("[SUCCESS] Both jobs recovered")
            break
    except Exception as e:
        print("[RETRY]",str(e),flush=True)

    time.sleep(10)
else:
    raise SystemExit("[ERROR] Recovery verification timed out")
PY

echo "[STEP 6] Verify MySQL consistency"

sudo mysql -NBe "$SQL" > "$RUN/mysql_after.tsv"

diff -u "$RUN/mysql_before.tsv" "$RUN/mysql_after.tsv"

echo "[SUCCESS] MySQL aggregate baseline unchanged"

bash scripts/verify_rt_b.sh

echo "[SUCCESS] RT-C automatic checkpoint recovery passed"
echo "[INFO] Evidence directory: $RUN"
