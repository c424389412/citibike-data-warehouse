"""Candidate namespace creation and final read-only verification/receipt."""
import argparse,json,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from common.spark_common import create_spark
from common.time_axis import feature_splits,target_epoch
from forecast.inc_model_config import model_path
from incremental.inc_publish import Store,require,verify_full
from incremental.verify_snapshot import NAMES
from dwd.publish_dwd import describe_properties
from pyspark.sql import functions as F
from pyspark.ml import PipelineModel

DB='bike_dw'
WAREHOUSE='hdfs://hadoop01:9000/bike-dw/warehouse'
RAW='hdfs://hadoop01:9000/bike-dw/raw/citibike'


def main():
    p=argparse.ArgumentParser();p.add_argument('action',choices=['inventory','bootstrap','finalize']);p.add_argument('--plan');a=p.parse_args()
    spark=create_spark('historical-rebuild-'+a.action)
    try:
        if a.action=='inventory':
            months=sorted(r[0] for r in spark.table(DB+'.dwd_trip_detail').select('source_month').distinct().collect())
            ods=sorted(r[0] for r in spark.table(DB+'.ods_trip_raw').select('source_month').distinct().collect())
            require(ods==months,'Production has unfinished ODS/DWD month; recover before rebuild')
            print('[INVENTORY] '+json.dumps(months),flush=True);return
        m=json.loads(a.plan); db=m['database']; root='hdfs://hadoop01:9000'+m['root']; store=Store(spark)
        require(db==DB and DB.startswith('bike_dw_rebuild_') and WAREHOUSE==root+'/warehouse' and RAW==root+'/raw/citibike','Candidate namespace mismatch')
        loc=WAREHOUSE+'/_managed'
        if a.action=='bootstrap':
            require(not spark.catalog.databaseExists(db) and not store.exists(root),'Candidate already exists; choose a new rebuild_id')
            spark.sql(f"CREATE DATABASE {db} LOCATION '{loc}'")
            print('[SUCCESS] Candidate namespace created:',db,flush=True);return
        actual={r[0]:r[1] for r in spark.sql(f'DESCRIBE DATABASE EXTENDED {db}').collect()}['Location'].rstrip('/')
        require(actual==loc,'Candidate database location mismatch')
        for t in spark.catalog.listTables(db):
            if t.isTemporary:continue
            full=db+'.'+t.name
            location=describe_properties(spark,f'DESCRIBE EXTENDED {full}').get('Location','')
            require(location.startswith(root+'/'),'Table escapes candidate root: '+full)
            for c in spark.catalog.listColumns(full):
                if c.isPartition:
                    for v in store.locations(full,c.name):
                        require(store.location(full,c.name,v).startswith(root+'/'),'Partition escapes candidate root: '+full)
        months=sorted(r[0] for r in spark.table(db+'.dwd_trip_detail').select('source_month').distinct().collect())
        require(months==m['months'],'Candidate month coverage mismatch')
        for month in months:
            receipt=store.read(RAW+'/'+month+'/_input.json')
            require(receipt['sha256']==m['inputs'][month]['sha256'],'Candidate raw receipt mismatch: '+month)
        verify_full(spark,months[-1])
        batch=m['batch']; start,end,train_end,valid_end,target=m['dates']; counts={}
        for name in NAMES:
            t=db+'.'+name+'_'+batch; counts[t]=spark.table(t).count(); require(counts[t]>0,'Empty candidate snapshot: '+t)
        scope=spark.table(db+'.ads_forecast_station_scope_'+batch); n=scope.count(); require(n==100 and scope.select('station_id').distinct().count()==n,'Invalid station scope')
        feat=spark.table(db+'.ads_station_forecast_features_'+batch)
        require({r.dataset:r['count'] for r in feat.groupBy('dataset').count().collect()}==feature_splits(start,end,train_end,valid_end,n),'Wrong feature splits')
        metrics=spark.table(db+'.ads_forecast_model_metrics_'+batch)
        selected=metrics.where((F.col('dataset')=='validation') & F.col('is_selected')).select('model_name').collect()
        require(len(selected)==1,'Invalid selected model')
        pred=spark.table(db+'.ads_station_forecast_result_'+batch)
        require(pred.count()==n and pred.select('station_id').distinct().count()==n and not pred.where((F.col('event_hour').cast('long')!=target_epoch(target))|(F.col('model_name')!=selected[0][0])).limit(1).count(),'Wrong prediction output')
        for name in ('linear_regression','random_forest','gbt'):
            model=PipelineModel.load(model_path(batch)+'/'+name)
            require(bool(model.stages),'Empty candidate model '+name)
        path=root+'/candidate_verified.json'
        store.write(path,dict(rebuild_id=m['rebuild_id'],database=db,months=months,batch=batch,analysis_start=start,analysis_end=end,snapshot_tables=counts,selected_model=selected[0][0],input_sha256={k:v['sha256'] for k,v in m['inputs'].items()},source_code_sha256=m['source_code_sha256'],status='candidate_verified_not_published'))
        print('[SUCCESS] Historical candidate verified (NOT published):',path,flush=True)
    finally:spark.stop()
if __name__=='__main__':main()
