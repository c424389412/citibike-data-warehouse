#!/usr/bin/env bash
# No writes to official warehouse/models/MySQL and no capture or failure injection.
set -Eeuo pipefail
cd "$(dirname "$(realpath "$0")")/../.."
mode=${1:---local}
[[ $# -le 1 && ( $mode == --local || $mode == --integration ) ]] || exit 2
python3 scripts/tests/test_time_axis.py
python3 scripts/tests/test_stage4_batch.py
python3 - <<'PY'
import ast,subprocess
from pathlib import Path
n=0
for folder in ('src','engineering','realtime','scripts'):
    for p in Path(folder).rglob('*.py'):
        if not p.is_symlink(): ast.parse(p.read_text(),filename=str(p));n+=1
    for p in Path(folder).rglob('*.sh'):
        if not p.is_symlink(): subprocess.run(['bash','-n',str(p)],check=True);n+=1
print('[SUCCESS] Business Python/Shell syntax:',n)
PY
if [[ $mode == --integration ]]; then
    source scripts/common/runtime.sh
    require_disk_gib "$RT_MIN_DISK_GIB"
    sudo -v
    bash scripts/run_spark.sh test_source_time_spark.py
    # Historical baseline is intentionally fixed for this regression only.
    bash scripts/run_spark.sh predict_next_hour.py --batch b202502 --target-hour '2025-02-28 00:00:00'
    bash scripts/realtime/publish_history_version.sh b202502 --check-only
    echo '[SUCCESS] Stage 4 read-only integration checks passed'
else
    echo '[SUCCESS] Stage 4 local checks passed; integration not run'
fi
