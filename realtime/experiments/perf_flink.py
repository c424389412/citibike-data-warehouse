import json,time,sys
from pathlib import Path
from pyflink.table import TableEnvironment,EnvironmentSettings
sys.path.insert(0,'/app/realtime/jobs')
from rt_aggregate import FIELDS
out=Path('/out'); results=[]; reference=None
# Bounded offline replay of archived DWD, using the same grouping and metrics as live SQL.
for i,p in enumerate((1,2,2,1)):
    t=TableEnvironment.create(EnvironmentSettings.in_batch_mode()); cfg=t.get_config()
    cfg.set('execution.target','local'); cfg.set('parallelism.default',str(p)); cfg.set('table.local-time-zone','UTC')
    cfg.set('taskmanager.numberOfTaskSlots','2')
    t.execute_sql(f"CREATE TEMPORARY TABLE dwd ({FIELDS}) WITH ('connector'='filesystem','path'='file:///out/dwd.jsonl','format'='json')")
    queries=[]
    for m in (5,15):
        queries.append(f'''SELECT {m} AS minutes, CAST(FLOOR(CAST(event_ms AS DECIMAL(20,0)) / {m*60000}) AS BIGINT)*{m*60000} AS bucket_ms, region_id, COUNT(*), COUNT(DISTINCT station_id), SUM(CAST(bikes AS BIGINT)), SUM(CAST(docks AS BIGINT)), SUM(CAST(CASE WHEN risk='EMPTY' THEN 1 ELSE 0 END AS BIGINT)), SUM(CAST(CASE WHEN risk='FULL' THEN 1 ELSE 0 END AS BIGINT)), SUM(CAST(CASE WHEN stale THEN 1 ELSE 0 END AS BIGINT)), SUM(CAST(CASE WHEN NOT metadata_known THEN 1 ELSE 0 END AS BIGINT)), SUM(CAST(delta_bikes AS BIGINT)), COUNT(delta_bikes) FROM dwd GROUP BY CAST(FLOOR(CAST(event_ms AS DECIMAL(20,0)) / {m*60000}) AS BIGINT)*{m*60000}, region_id''')
    query=' UNION ALL '.join(queries)
    (out/f'flink_{i}.plan.txt').write_text(t.explain_sql(query))
    start=time.perf_counter()
    with t.execute_sql(query).collect() as it: rows=sorted(tuple(r) for r in it)
    sec=time.perf_counter()-start
    assert rows
    if reference is None:reference=rows
    else:assert reference==rows,'Flink replay result mismatch'
    results.append(dict(parallelism=p,seconds=sec,rows=len(rows)))
    print('[BENCH] bounded Flink SQL',p,round(sec,3),len(rows),flush=True)
(out/'flink_results.json').write_text(json.dumps(results,indent=2))
(out/'flink_rows.json').write_text(json.dumps(reference))
