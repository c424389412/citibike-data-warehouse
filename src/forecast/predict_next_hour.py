"""Read-only one-hour inference using published model/scope and lagged DWS data."""
import sys,argparse
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from pyspark.sql import functions as F
from pyspark.ml import PipelineModel
from common.spark_common import create_spark
from common.time_axis import target_epoch
from common.batch_contract import batch_id
from forecast.feature_common import build_features
from forecast.columns import FEATURE_COLUMNS
from forecast.training import BASELINES,prediction_column,check_prediction
from forecast.inc_model_config import snapshot,model_path
from incremental.inc_publish import Store,ROOT,require


def main():
    p=argparse.ArgumentParser();p.add_argument('--batch',required=True,type=batch_id);p.add_argument('--target-hour',required=True);a=p.parse_args()
    epoch=target_epoch(a.target_hour)
    spark=create_spark('bike-next-hour-inference')
    try:
        store=Store(spark);manifest=store.read(f'{ROOT}/completed_batches/{a.batch}.json')
        require(manifest['snapshot']==a.batch,'Manifest version mismatch')
        # Model selection/training must precede this target; avoid replay with a model from the future.
        from common.time_axis import hour_bounds
        require(epoch>=hour_bounds(manifest['analysis_end'],manifest['analysis_end'])[1], 'Target must follow the model analysis interval; use historical replay for test samples')
        scope=spark.table(snapshot('bike_dw.ads_forecast_station_scope',a.batch)).select('station_id')
        n=scope.count();require(n>0 and scope.distinct().count()==n,'Invalid station scope')
        history=spark.table('bike_dw.dws_station_flow_1h').where(F.col('event_hour').cast('long').between(epoch-168*3600,epoch-3600))
        require(history.select('event_hour').distinct().count()==168,'Incomplete platform history: no forecast generated')
        require(not history.groupBy('station_id','event_hour').count().where('count>1').limit(1).count(),'Duplicate station hours')
        cols=['departures','arrivals','repaired_departures','repaired_arrivals','anomaly_departures','anomaly_arrivals']
        grid=scope.crossJoin(spark.range(epoch-168*3600,epoch+3600,3600).selectExpr('timestamp_seconds(id) AS event_hour'))
        grid=grid.join(history.select('station_id','event_hour',*cols).withColumn('is_observed',F.lit(1)),['station_id','event_hour'],'left').fillna(0,subset=cols+['is_observed'])
        features=build_features(grid,'1900-01-01','1900-01-02').where(F.col('event_hour').cast('long')==epoch).select('station_id','event_hour',*FEATURE_COLUMNS)
        require(features.count()==n,'Incomplete feature scope')
        name=manifest['selected_model']
        if name in BASELINES: result=features.withColumn('prediction',F.col(BASELINES[name]).cast('double'))
        elif name in ('linear_regression','random_forest','gbt'):
            result=PipelineModel.load(model_path(a.batch)+'/'+name).transform(features)
        else: raise ValueError('Unknown selected model')
        result=result.select('station_id','event_hour',prediction_column(True).alias('prediction'))
        check_prediction(result,n)
        result.orderBy('station_id').show(n,truncate=False)
        print('[SUCCESS] Read-only next-hour predictions:',a.batch,name,n)
    finally:spark.stop()
if __name__=='__main__':main()
