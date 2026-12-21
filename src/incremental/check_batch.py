"""Read-only preflight for the existing append-only publication protocol."""
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import argparse
from common.spark_common import create_spark
from incremental.inc_publish import Store,ROOT,require
from pyspark.sql import functions as F


def check(spark,month,attempt,marked=()):
    store=Store(spark)
    base=f'{ROOT}/{month}/{attempt}'
    months={r[0] for r in spark.table('bike_dw.dwd_trip_detail').select('source_month').distinct().collect()}
    require(not any(m>month for m in months),'Historical insertion/replacement requires a separate rebuild; no writes performed')
    # The baseline has no incremental journal. Every later journaled source month
    # must have at least one completed snapshot before another month starts.
    completed_root=ROOT+'/completed_batches'
    for earlier in sorted(m for m in months if m<month):
        path=ROOT+'/'+earlier
        if not store.exists(path):
            continue
        active=[]
        for entry in store.fs.listStatus(store.Path(path)):
            attempt_path=str(entry.getPath().toString())
            if entry.isDirectory() and store.exists(attempt_path+'/trip.json') and not store.exists(attempt_path+'/trip.rollback'):
                active.append(entry.getPath().getName())
        if not active: continue
        require(len(active)==1,'Multiple active attempts for '+earlier)
        receipts=[]
        if store.exists(completed_root):
            for entry in store.fs.listStatus(store.Path(completed_root)):
                if entry.getPath().getName().startswith('b'+earlier) and entry.getPath().getName().endswith('.json'):
                    receipts.append(store.read(str(entry.getPath().toString())))
        require(any(r.get('source_month')==earlier and r.get('attempt')==active[0] for r in receipts),
                'Earlier published month lacks completion manifest: '+earlier)
    ods_months=store.locations('bike_dw.ods_trip_raw','source_month')
    require(not (ods_months-months-{month}), 'Another ODS month is not yet published; recover it before adding a batch')
    if month in months:
        require(store.exists(base+'/trip.json') and not store.exists(base+'/trip.rollback'),'Published month belongs to another attempt or legacy baseline')
    for stage in ('trip','event','dws','daily'):
        require(not store.exists(base+'/'+stage+'.rollback'),'Attempt has been rolled back')
    tables={'ods':['ods_trip_raw'],'dimension':['dim_station_monthly','dim_station_name_map'],
            'repair':['dq_station_repair'],'audit':['dq_trip_audit_monthly'],'hourly_quality':['dq_station_quality_1h']}
    for step in marked:
        for name in tables.get(step,[]):
            table='bike_dw.'+name
            require(spark.catalog.tableExists(table),'Marked stage missing table: '+table)
            # Repair may validly contain no eligible records; require table and partition metadata.
            require(month in store.locations(table,'source_month'),'Marked stage missing partition: '+table+' '+month)
            if step!='repair':require(spark.table(table).where(F.col('source_month')==month).limit(1).count()>0,'Marked stage empty: '+table)
    print('[SUCCESS] Batch publication preflight:',month,attempt)

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--month',required=True);p.add_argument('--attempt',required=True);p.add_argument('--marked',nargs='*',default=[]);a=p.parse_args()
    import re
    if not re.fullmatch(r'[0-9]{4}(0[1-9]|1[0-2])',a.month) or not re.fullmatch(r'a[1-9][0-9]*',a.attempt):p.error('Invalid batch')
    spark=create_spark('batch-preflight')
    try:check(spark,a.month,a.attempt,a.marked)
    finally:spark.stop()
