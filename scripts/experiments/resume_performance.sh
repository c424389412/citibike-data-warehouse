#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$(realpath "$0")")/../.."
sudo -v
ROOT=$PWD
RUN=$(find "$ROOT/logs/performance" -mindepth 1 -maxdepth 1 -type d | sort | tail -n 1)

for f in spark_results.json clean_results.json dwd.jsonl ods.jsonl jobs_before.json; do
    test -s "$RUN/$f" || {
        echo "[ERROR] Missing $RUN/$f"
        exit 1
    }
done

sha256sum -c "$RUN/input.sha256"

echo "[STEP] Resume Flink benchmark: $RUN"

JAVA_OPTS=$(sed -n 's/^env.java.opts.all: //p' deploy/realtime/config.yaml)
[[ "$JAVA_OPTS" == *--add-opens=java.base/java.util=ALL-UNNAMED* ]]
for script in perf_flink.py; do
 sudo docker run --rm --network none --hostname bike-perf-local --add-host bike-perf-local:127.0.0.1 --cpus 2 --memory 3g \
 -e "JAVA_TOOL_OPTIONS=$JAVA_OPTS -Xmx1536m" \
 --mount "type=bind,source=$ROOT/realtime,target=/app/realtime,readonly" \
 --mount "type=bind,source=$RUN,target=/out" \
 bike-flink:1.20.3 /opt/pyflink/bin/python "/app/realtime/tests/$script"
done
python3 - "$RUN" <<'PY'
import json,statistics,sys
from pathlib import Path
p=Path(sys.argv[1]); groups={}
for f in ('spark_results','flink_results','clean_results'):
 for r in json.loads((p/(f+'.json')).read_text()):
  key=r['label'].rsplit('_',1)[0] if 'label' in r else f+'_'+str(r.get('parallelism',r.get('mode')))
  groups.setdefault(key,[]).append(r['seconds'])
summary={k:dict(seconds=v,median_seconds=statistics.median(v)) for k,v in groups.items()}
(p/'summary.json').write_text(json.dumps(summary,indent=2)); print(json.dumps(summary,indent=2))
PY
bash scripts/verify_rt_b.sh
curl -fsS http://127.0.0.1:8081/jobs/overview > "$RUN/jobs_after.json"
python3 - "$RUN" <<'PY'
import json,sys
from pathlib import Path
p=Path(sys.argv[1]); get=lambda f:{j['jid'] for j in json.loads((p/f).read_text())['jobs'] if j['state']=='RUNNING'}
assert get('jobs_before.json')==get('jobs_after.json') and len(get('jobs_after.json'))==2
PY
echo "[SUCCESS] Performance comparisons completed: $RUN"
