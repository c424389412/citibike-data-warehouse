"""Persist a completed batch manifest after all stages and model artifacts pass checks."""

# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

import argparse
import hashlib
from datetime import date, datetime, timezone
from pathlib import Path
from pyspark.sql import functions as F
from common.spark_common import create_spark
from common.time_axis import feature_splits, local_hour_counts, target_epoch
from incremental.inc_publish import Store, ROOT, TABLES, require
from forecast.inc_model_config import batch_id, snapshot, model_path


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--month', required=True)
    p.add_argument('--attempt', required=True)
    p.add_argument('--batch', required=True, type=batch_id)
    p.add_argument('--start', required=True, type=date.fromisoformat)
    p.add_argument('--end', required=True, type=date.fromisoformat)
    p.add_argument('--train-end', required=True, type=date.fromisoformat)
    p.add_argument('--valid-end', required=True, type=date.fromisoformat)
    p.add_argument('--target-hour', required=True)
    a = p.parse_args()
    import re
    if not re.fullmatch(r'\d{4}(0[1-9]|1[0-2])',a.month) or not re.fullmatch(r'a[1-9]\d*',a.attempt):
        p.error('Invalid month or attempt')
    if not a.batch.startswith('b'+a.month):
        p.error('Snapshot ID does not match source month')
    spark = create_spark('citibike-inc-finalize')
    try:
        store = Store(spark)
        base = f'{ROOT}/{a.month}/{a.attempt}'
        for stage in TABLES:
            require(store.exists(f'{base}/{stage}.done') and not store.exists(f'{base}/{stage}.rollback'), 'Stage not committed: '+stage)
        plans = {stage:store.read(f'{base}/{stage}.json') for stage in TABLES}
        # Check that the batch's published paths still represent the active versions.
        for plan in plans.values():
            registered=store.locations(plan['table'],plan['column'])
            for c in plan['changes']:
                require(store.current(plan['table'],plan['column'],c['value'],registered)==c['new'],'Stage has been superseded; do not finalize old batch')
        names=['ads_platform_daily','ads_hourly_pattern','ads_station_od','ads_station_profile',
               'ads_station_pressure_daily','ads_station_quality_impact','ads_forecast_station_scope',
               'ads_station_forecast_features','ads_forecast_model_metrics','ads_forecast_evaluation','ads_station_forecast_result']
        counts={}
        for name in names:
            table=snapshot('bike_dw.'+name,a.batch)
            n=spark.table(table).count()
            require(n>0,'Empty table '+table)
            counts[table]=n
        def tab(name): return spark.table(snapshot('bike_dw.'+name,a.batch))
        scope=tab('ads_forecast_station_scope')
        features=tab('ads_station_forecast_features')
        metrics=tab('ads_forecast_model_metrics')
        evals=tab('ads_forecast_evaluation')
        pred=tab('ads_station_forecast_result')
        n=scope.count()
        days=(a.end-a.start).days+1
        expected=feature_splits(a.start,a.end,a.train_end,a.valid_end,n)
        require(n==100 and scope.select('station_id').distinct().count()==n,'Invalid forecast scope')
        require({r.dataset:r['count'] for r in features.groupBy('dataset').count().collect()}==expected,'Invalid feature splits')
        require(features.select('station_id','event_hour').distinct().count()==sum(expected.values()),'Duplicate feature keys')
        require(metrics.count()==10 and metrics.select('dataset','model_name').distinct().count()==10,'Invalid model metrics')
        require(not metrics.where(F.col('model_version')!=a.batch).limit(1).count(),'Wrong metrics version')
        selected=metrics.where("dataset='validation' AND is_selected").select('model_name').collect()
        require(len(selected)==1,'Invalid selected model')
        winner=selected[0].model_name
        require(evals.count()==expected['test']*5 and evals.select('station_id','event_hour','model_name').distinct().count()==expected['test']*5,'Invalid evaluation size or keys')
        require(not evals.where(F.col('model_version')!=a.batch).limit(1).count(),'Wrong evaluation version')
        require(pred.count()==n and pred.select('station_id','event_hour').distinct().count()==n,'Invalid batch predictions')
        require(not pred.where((F.col('model_name')!=winner)|(F.col('model_version')!=a.batch)|(F.col('event_hour').cast('long')!=target_epoch(a.target_hour))).limit(1).count(),'Wrong prediction metadata')
        for name in ['linear_regression','random_forest','gbt']:
            require(store.exists(f'{model_path(a.batch)}/{name}/metadata'),'Model artifact missing '+name)
        require(tab('ads_platform_daily').count()==days and tab('ads_hourly_pattern').count()==len(local_hour_counts(a.start,a.end)),'Unexpected platform summary size')
        for name in ['ads_station_od','ads_station_profile','ads_station_pressure_daily','ads_station_quality_impact']:
            require(not tab(name).where((F.col('analysis_start')!=F.lit(a.start))|(F.col('analysis_end')!=F.lit(a.end))).limit(1).count(),'Incorrect analysis range '+name)
        source_counts={r.source_month:r['count'] for r in spark.table('bike_dw.dwd_trip_detail').groupBy('source_month').count().collect()}
        files={}
        for folder in ('src','sql'):
            for f in sorted((Path(__file__).resolve().parents[2]/folder).rglob('*.py' if folder=='src' else '*.sql')):
                files[f.relative_to(Path(__file__).resolve().parents[2]).as_posix()]=hashlib.sha256(f.read_bytes()).hexdigest()
        manifest={'source_month':a.month,'attempt':a.attempt,'snapshot':a.batch,'analysis_start':str(a.start),'analysis_end':str(a.end),
                  'train_end':str(a.train_end),'validation_end':str(a.valid_end),'target_hour_new_york':a.target_hour,
                  'source_month_counts':source_counts,'affected_event_dates':plans['event']['values'],'publication_plan':base,
                  'snapshot_tables':counts,'model_root':model_path(a.batch),'selected_model':winner,'feature_splits':expected,'source_sha256':files}
        receipt_path=f'/bike-dw/raw/citibike/{a.month}/_input.json'
        if store.exists(receipt_path):
            receipt=store.read(receipt_path)
            require(receipt.get('month')==a.month and re.fullmatch(r'[0-9a-f]{64}',receipt.get('sha256','')), 'Invalid raw input receipt')
            manifest['input_sha256']=receipt['sha256']
        root=ROOT+'/completed_batches'
        store.mkdir(root)
        path=f'{root}/{a.batch}.json'
        if store.exists(path):
            old=store.read(path)
            old.pop('completed_at_utc',None)
            require(old==manifest,'Completed manifest differs from this execution')
        else:
            store.write(path,{**manifest,'completed_at_utc':datetime.now(timezone.utc).isoformat()})
        print('[SUCCESS] BATCH MANIFEST:',path,flush=True)
        print('[SUCCESS] INC completed:',a.batch,counts,flush=True)
    finally:
        spark.stop()

if __name__=='__main__':
    main()
