#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$(realpath "$0")")/../.."
trap 'echo "[ERROR] Performance stage failed at line $LINENO" >&2' ERR
sudo -v
ROOT=$PWD
RUN="$ROOT/logs/performance/$(date +%Y%m%d_%H%M%S)"
mkdir -p "$RUN"
[[ $(df -B1 --output=avail / | tail -1) -ge $((6*1024**3)) ]] || { echo '[STOP] Need at least 6 GiB available'; exit 1; }
if sudo docker ps --format '{{.Names}}' | grep -q '^bike-rt-producer-run-'; then echo '[STOP] Producer active'; exit 1; fi
bash scripts/verify_rt_b.sh
sudo mysql -NBe 'SELECT history_match,COUNT(*) FROM bike_dw.rt_station_fusion GROUP BY history_match' | tee "$RUN/history_match.tsv"
curl -fsS http://127.0.0.1:8081/jobs/overview > "$RUN/jobs_before.json"
for layer in ods dwd; do
 sudo docker exec hadoop01 hdfs dfs -ls -R "/bike-dw/realtime/$layer" > "$RUN/${layer}_listing.txt"
 mapfile -t paths < <(awk '$1 ~ /^-/ && $NF !~ /\/\./ {print $NF}' "$RUN/${layer}_listing.txt")
 ((${#paths[@]}>0))
 sudo docker exec hadoop01 hdfs dfs -cat "${paths[@]}" > "$RUN/$layer.jsonl"
done
sha256sum "$RUN"/{ods,dwd}.jsonl > "$RUN/input.sha256"
echo '[STEP] Spark offline benchmarks'
sudo docker run --rm --name bike-perf-spark --hostname spark-client \
 --network bike-dw_bike-dw-net --network hive-test-net --cpus 2 --memory 3g \
 --mount type=bind,source=/usr/share/zoneinfo,target=/usr/share/zoneinfo,readonly \
 --mount "type=bind,source=$ROOT/src,target=/app/src,readonly" \
 --mount "type=bind,source=$ROOT/sql,target=/app/sql,readonly" \
 --mount "type=bind,source=$ROOT/deploy/spark/conf/spark-defaults.conf,target=/opt/spark/conf/spark-defaults.conf,readonly" \
 --mount "type=bind,source=$ROOT/deploy/spark/hive-client-libs,target=/opt/hive-client-libs,readonly" \
 --mount "type=bind,source=$RUN,target=/out" \
 bike-spark:3.5.8 spark-submit --master 'local[2]' --driver-memory 1536m \
 --conf spark.driver.host=127.0.0.1 --conf spark.driver.bindAddress=127.0.0.1 --conf spark.ui.enabled=false \
 --conf spark.sql.session.timeZone=America/New_York /app/src/experiments/perf_spark.py

echo '[STEP] Isolated Flink bounded replay and cleaning benchmark'
# Reuse Java options already verified in production. No Kafka or JDBC connectivity required.
JAVA_OPTS=$(sed -n 's/^env.java.opts.all: //p' deploy/realtime/config.yaml)
[[ "$JAVA_OPTS" == *--add-opens=java.base/java.util=ALL-UNNAMED* ]]
for script in perf_clean.py perf_flink.py; do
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
