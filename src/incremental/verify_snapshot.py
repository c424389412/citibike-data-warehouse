"""Read-only verification of published snapshot tables and saved model metadata."""
import argparse,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from common.spark_common import create_spark
from common.batch_contract import batch_id
from forecast.inc_model_config import model_path
from incremental.inc_publish import Store,ROOT,require

NAMES=('ads_platform_daily','ads_hourly_pattern','ads_station_od','ads_station_profile',
       'ads_station_pressure_daily','ads_station_quality_impact','ads_forecast_station_scope',
       'ads_station_forecast_features','ads_forecast_model_metrics','ads_forecast_evaluation',
       'ads_station_forecast_result')


def verify(spark,batch):
    store=Store(spark)
    m=store.read(f'{ROOT}/completed_batches/{batch}.json')
    require(m.get('snapshot')==batch,'Manifest version mismatch')
    expected={f'bike_dw.{n}_{batch}' for n in NAMES}
    tables=m.get('snapshot_tables',{})
    require(expected.issubset(tables),'Missing required snapshot tables in manifest')
    for name in sorted(expected):
        require(spark.catalog.tableExists(name),'Missing snapshot: '+name)
        count=spark.table(name).count()
        require(count>0 and count==int(tables[name]),'Snapshot count mismatch: '+name)
        print('[CHECK]',name,count,flush=True)
    for name in ('linear_regression','random_forest','gbt'):
        require(store.exists(f'{model_path(batch)}/{name}/metadata'),'Missing model metadata: '+name)
    print('[SUCCESS] Snapshot tables and model metadata verified:',batch,flush=True)


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--batch',required=True,type=batch_id);a=p.parse_args()
    spark=create_spark('bike-snapshot-verification')
    try:verify(spark,a.batch)
    finally:spark.stop()
