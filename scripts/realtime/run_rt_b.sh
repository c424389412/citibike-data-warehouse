#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$(realpath "$0")")/../.."
source scripts/common/runtime.sh
trap 'echo "[ERROR] RT-B submission failed at line $LINENO; inspect jobs before retry" >&2' ERR
mkdir -p logs
sudo -v
# Require no active job and no prior RT-B submission marker; recovery is explicit.
[[ ! -e logs/rt_b_submitted ]] || { echo '[STOP] RT-B was submitted before; use status or explicit recovery, not fresh earliest replay'; exit 1; }
curl -fsS "$RT_API"/jobs/overview | python3 -c 'import json,sys; assert all(j["state"] in ("FINISHED","FAILED","CANCELED") for j in json.load(sys.stdin)["jobs"]), "Active job exists"'
# Preserve evidence even if second job fails. No automatic retry from earliest.
touch logs/rt_b_submitted
"${rt_flink[@]}" run "${rt_submit_args[@]}" -py /app/realtime/jobs/rt_clean.py -pyfs /app/realtime/jobs/rt_logic.py 2>&1 | tee logs/rt_b_clean_submit.log
"${rt_flink[@]}" run "${rt_submit_args[@]}" -py /app/realtime/jobs/rt_aggregate.py 2>&1 | tee logs/rt_b_aggregate_submit.log
for i in $(seq 1 40); do
  if curl -fsS "$RT_API"/overview | python3 -c 'import json,sys; assert json.load(sys.stdin)["jobs-running"]>=2' 2>/dev/null; then echo '[SUCCESS] Both RT-B jobs running'; exit 0; fi
  sleep 3
done
echo '[ERROR] Both jobs did not enter RUNNING'; exit 1
