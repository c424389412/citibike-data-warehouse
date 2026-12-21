
# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

import json,time,statistics
from pathlib import Path
from pyspark.sql import SparkSession,functions as F

out=Path('/out'); sql=Path('/app/sql/dws/dws_station_flow_1h.sql').read_text()
spark=SparkSession.builder.appName('bike-perf-offline').enableHiveSupport().getOrCreate()
spark.sparkContext.setLogLevel('WARN')
results=[]
def record(label,fn):
    spark.sparkContext.setJobGroup(label,label)
    t=time.perf_counter(); value=fn(); elapsed=time.perf_counter()-t
    spark.sparkContext.clearJobGroup() if hasattr(spark.sparkContext,'clearJobGroup') else spark.sparkContext.setLocalProperty('spark.jobGroup.id',None)
    results.append(dict(label=label,seconds=elapsed)); print('[BENCH]',label,round(elapsed,3),flush=True); return value
try:
    events=spark.table('bike_dw.dwd_station_event'); events.createOrReplaceTempView('dwd_station_event')
    print('[CHECK] source events',events.count(),flush=True)
    # Compare the same day predicate, with and without an explicit partition restriction.
    d='2025-02-15'; base=events.where(F.to_date('event_hour')==F.lit(d).cast('date'))
    opt=base.where(F.col('event_date')==F.lit(d).cast('date'))
    for name,df in [('scan_base',base),('scan_pruned',opt)]:
        q=df.groupBy('station_id','event_type').count()
        (out/(name+'.plan.txt')).write_text(q._jdf.queryExecution().toString())
    def scan(df):return sorted(tuple(r) for r in df.groupBy('station_id','event_type').count().collect())
    for i,order in enumerate([('base','pruned'),('pruned','base')]):
        rows={n:record(f'scan_{n}_{i}',lambda n=n:scan(base if n=='base' else opt)) for n in order}
        assert rows['base']==rows['pruned'] and rows['base'], 'Partition pruning changes results'
    # Full DWS SQL, materialized locally; exact multiset comparison with production.
    for i,order in enumerate([(4,12),(12,4)]):
        paths={}
        for n in order:
            spark.conf.set('spark.sql.shuffle.partitions',str(n)); spark.conf.set('spark.sql.adaptive.enabled','true')
            q=spark.sql(sql); path=f'file:///tmp/bike-perf-dws-{n}-{i}'
            (out/f'dws_{n}_{i}.plan.txt').write_text(q._jdf.queryExecution().toString())
            record(f'dws_{n}_{i}',lambda:q.write.mode('errorifexists').parquet(path)); paths[n]=path
        a,b=[spark.read.parquet(paths[n]) for n in (4,12)]
        prod=spark.table('bike_dw.dws_station_flow_1h').select(*a.columns)
        for x,y in [(a,b),(b,a),(a,prod),(prod,a)]:assert x.exceptAll(y).limit(1).count()==0,'DWS multiset mismatch'
        print('[CHECK] Full DWS exact comparison passed',a.count(),flush=True)
        import shutil
        for path in paths.values():shutil.rmtree(path.removeprefix('file://'))
    (out/'spark_results.json').write_text(json.dumps(results,indent=2))
finally:spark.stop()
