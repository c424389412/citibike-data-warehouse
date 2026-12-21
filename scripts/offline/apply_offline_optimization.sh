#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$(realpath "$0")")/../.."
python3 - <<'PY'
from pathlib import Path
import shutil
edits={
 'src/incremental/inc_publish.py':("    spark = create_spark('citibike-inc-' + a.stage)\n    try:", "    spark = create_spark('citibike-inc-' + a.stage)\n    try:\n        if a.stage == 'dws' and not a.rollback:\n            spark.conf.set('spark.sql.shuffle.partitions', '12')\n            print('[OPT] DWS shuffle partitions=12', flush=True)"),
 'src/dws/dws_station_flow_1h.py':('        # 1. 读取正式DWD事件表','        spark.conf.set("spark.sql.shuffle.partitions", "12")\n        print("[OPT] DWS shuffle partitions=12")\n\n        # 1. 读取正式DWD事件表')}
changes=[]
for path,(old,new) in edits.items():
 p=Path(path); s=p.read_text()
 if new in s: continue
 assert s.count(old)==1, f'Unexpected source: {p}'
 updated=s.replace(old,new); compile(updated,str(p),'exec'); changes.append((p,updated))
for p,s in changes:
 backup=p.with_suffix(p.suffix+'.bak.optimization')
 assert not backup.exists(),backup
 shutil.copy2(p,backup); p.write_text(s)
# Current production date-partition predicates already match the tested optimization.
assert "F.col('event_date').isin(affected)" in Path('src/incremental/inc_publish.py').read_text()
assert 'F.col("event_date").between(start, end)' in Path('src/ads/ads_operations.py').read_text()
print('[SUCCESS] DWS-specific shuffle policy installed; existing partition pruning retained')
PY
