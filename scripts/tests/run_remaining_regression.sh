#!/usr/bin/env bash
# Default: no cluster writes, no capture, no fault injection, no model retraining.
set -Eeuo pipefail
cd "$(dirname "$(realpath "$0")")/../.."
mode=${1:---local}
[[ $# -le 1 && ( $mode == --local || $mode == --integration ) ]] || exit 2
python3 scripts/tests/test_time_axis.py
python3 scripts/tests/test_stage4_batch.py
python3 scripts/tests/test_stage4_hardening.py
python3 scripts/tests/test_rebuild_candidate.py
python3 - <<'PY'
import ast,subprocess
from pathlib import Path
n=0
for d in ('src','engineering','realtime','scripts'):
    for p in Path(d).rglob('*'):
        if p.is_symlink() or not p.is_file():continue
        if p.suffix=='.py':ast.parse(p.read_text(),filename=str(p));n+=1
        elif p.suffix=='.sh':subprocess.run(['bash','-n',str(p)],check=True);n+=1
print('[SUCCESS] Python/Shell syntax:',n)
PY
if [[ $mode == --integration ]]; then
    sudo -v
    # Explicit use of the same lock and cluster lifecycle as Airflow.
    python3 - <<'PY'
import sys
sys.path.insert(0,'engineering')
import ops
with ops.lock():
    ops.disk(ops.RT_MIN_GIB);ops.producer_guard()
    with ops.spark_services():
        ops.invoke(['bash','scripts/run_spark.sh','test_source_time_spark.py'],timeout=1200)
        ops.invoke(['bash','scripts/run_spark.sh','test_time_axis_spark.py'],timeout=1200)
        ops.invoke(['bash','scripts/run_spark.sh','rebuild_admin.py','inventory'],timeout=300)
PY
    echo '[SUCCESS] Remaining read-only integration regression passed (candidate rebuild and publication NOT tested)'
else
    echo '[SUCCESS] Remaining local regression passed (no cluster writes)'
fi
