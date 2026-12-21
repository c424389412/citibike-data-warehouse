#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$(realpath "$0")")/../.."
source scripts/common/runtime.sh
RUN=$(realpath "${1:?Provide optimization evidence directory}")
[[ "$RUN" == "$PWD/logs/optimization_migration/"* ]]
path=$(cat "$RUN/clean.savepoint")
[[ "$path" == hdfs://hadoop01:9000/bike-dw/realtime/savepoints/*/clean/savepoint-* ]]
# Refuse if any clean job remains active. Recovery is explicit, not earliest replay.
curl -fsS "$RT_API"/jobs/overview | python3 -c 'import json,sys; assert not any(j["name"]=="bike-rt-b-clean-v1" and j["state"] not in ("FINISHED","FAILED","CANCELED") for j in json.load(sys.stdin)["jobs"])'
sudo docker exec hadoop01 hdfs dfs -test -e "$path/_metadata"
[[ ! -e "$RUN/rt_clean.original.py" ]] || { echo '[STOP] Migration already committed; choose a current recovery point'; exit 1; }
"${rt_flink[@]}" run "${rt_submit_args[@]}" -s "$path" -py /app/realtime/jobs/rt_clean.py -pyfs /app/realtime/jobs/rt_logic.py
