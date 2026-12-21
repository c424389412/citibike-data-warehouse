"""Period-wide ADS refresh; immutable versioned tables retain earlier snapshots."""

# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

import argparse
from datetime import date, timedelta
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from common.spark_common import create_spark
from incremental.inc_publish import require, equal
import ads.ads_operations as ops
import ads.ads_platform_overview as platform
from ads.hourly_validation import validate_hourly_pattern


def publish(spark, df, name, keys, batch):
    table = f'bike_dw.{name}_{batch}'
    df = df.persist()
    try:
        rows = df.count()
        require(rows > 0 and rows == df.select(*keys).distinct().count(), 'Invalid keys: ' + table)
        if not spark.catalog.tableExists(table):
            df.write.format('parquet').mode('errorifexists').saveAsTable(table)
        saved = spark.table(table)
        require(rows == saved.count(), 'Published count mismatch: ' + table)
        # Floating point aggregates may differ by tiny rounding errors on recomputation.
        # Compare exact stored values for discrete fields, tolerance for floating fields.
        from pyspark.sql.types import FloatType, DoubleType
        numeric = [f.name for f in df.schema if isinstance(f.dataType, (FloatType, DoubleType))]
        discrete = [c for c in df.columns if c not in numeric]
        equal(df.select(*discrete), saved.select(*discrete), table + ' discrete')
        if numeric:
            joined = df.alias('a').join(saved.alias('b'), keys)
            bad = F.lit(False)
            for c in numeric:
                a, b = F.col('a.' + c), F.col('b.' + c)
                bad = bad | (a.isNull() != b.isNull()) | F.coalesce(F.isnan(a) | F.isnan(b) | (F.abs(a-b) > 1e-8 * F.greatest(F.lit(1.0), F.abs(a), F.abs(b))), F.lit(False))
            require(not joined.where(bad).limit(1).count(), 'Published numeric mismatch: ' + table)
        print('[SUCCESS] Snapshot:', table, rows, flush=True)
    finally:
        df.unpersist()


def prepare(spark, start, end):
    hourly = ops.read_dates(spark,'bike_dw.dws_station_flow_1h',start,end)
    daily = ops.read_dates(spark,'bike_dw.ads_station_demand_daily',start,end)
    trip = spark.table('bike_dw.dwd_trip_detail').where(F.to_date('started_at').between(start,end))
    quality = spark.table('bike_dw.dq_station_quality_1h').where(F.to_date('event_hour').between(start,end))
    for name, frame in [('hourly_input',hourly),('daily_input',daily),('trip_input',trip),('quality_input',quality)]:
        frame.createOrReplaceTempView(name)
    return hourly, trip


def platform_outputs(spark, hourly, trip, start, end, batch):
    days = [start + timedelta(days=i) for i in range((end-start).days+1)]
    daily = platform.run_sql(spark,'ads_platform_daily.sql')
    pattern = platform.run_sql(spark,'ads_hourly_pattern.sql')
    totals = hourly.selectExpr('SUM(departures) AS departures','SUM(arrivals) AS arrivals').first().asDict()
    expected = {**totals,'total_orders':trip.count(),'days':len(days),'unique_days':len(days),'invalid_rows':0}
    from common.quality_checks import validate_metrics
    validate_metrics(daily,[
        'COUNT(*) AS days','COUNT(DISTINCT event_date) AS unique_days','SUM(total_orders) AS total_orders',
        'SUM(departures) AS departures','SUM(arrivals) AS arrivals',
        '''COUNT_IF(departures IS NULL OR arrivals IS NULL OR candidate_departures IS NULL
        OR candidate_arrivals IS NULL OR missing_departures IS NULL OR missing_arrivals IS NULL
        OR repaired_arrivals IS NULL OR quality_repaired_arrivals IS NULL
        OR total_orders <> candidate_departures OR departures + missing_departures <> candidate_departures
        OR arrivals + missing_arrivals <> candidate_arrivals OR repaired_arrivals <> quality_repaired_arrivals
        OR departures-arrivals <> net_outflow) AS invalid_rows'''], expected,'Incremental platform')
    validate_hourly_pattern(pattern,start,end,totals,'Incremental hourly pattern')
    publish(spark,daily,'ads_platform_daily',['event_date'],batch)
    publish(spark,pattern,'ads_hourly_pattern',['day_type','hour_of_day'],batch)


def operation(spark, module, hourly, trip, start, end, batch):
    if module == 'od':
        event = spark.table('bike_dw.dwd_station_event').join(trip.select('source_month','ride_id'),['source_month','ride_id'],'left_semi')
        event.createOrReplaceTempView('od_event_input')
    if module == 'profile':
        # The latest observed monthly dimension within the analysis months is a reporting attribute.
        # No use of this dimension in model training features.
        dim = spark.table('bike_dw.dim_station_monthly').where(F.col('source_month').between(start.strftime('%Y%m'),end.strftime('%Y%m')))
        require(not dim.groupBy('station_id','source_month').count().where('count <> 1').limit(1).count(),'Duplicate dimension keys')
        dim = dim.withColumn('rn',F.row_number().over(Window.partitionBy('station_id').orderBy(F.desc('source_month')))).where('rn=1')
        dim.select('station_id','representative_name',F.col('latitude').alias('median_lat'),F.col('longitude').alias('median_lng')).createOrReplaceTempView('station_input')
    name, keys = ops.MODULES[module]
    df = spark.sql((ops.SQL_DIR / (name+'.sql')).read_text(encoding='utf-8')).withColumn('analysis_start',F.lit(start)).withColumn('analysis_end',F.lit(end)).persist()
    try:
        summary = ops.validate_od(spark,df) if module == 'od' else ops.validate_flow_module(df,hourly,module)
        require(summary['rows'] == summary['unique_keys'] and summary['rows'] > 0,'Duplicate or empty ADS keys')
        publish(spark,df,name,keys,batch)
    finally:
        df.unpersist()


def main():
    import re
    p=argparse.ArgumentParser()
    p.add_argument('module',choices=['platform',*ops.MODULES])
    p.add_argument('--batch',required=True)
    p.add_argument('--start',required=True,type=date.fromisoformat)
    p.add_argument('--end',required=True,type=date.fromisoformat)
    a=p.parse_args()
    if not re.fullmatch(r'b\d{6}(?:_[a-z0-9]+)?',a.batch) or a.start>a.end:
        p.error('Invalid batch or dates')
    spark=create_spark('citibike-inc-ads-'+a.module)
    try:
        hourly,trip=prepare(spark,a.start,a.end)
        if a.module=='platform':
            platform_outputs(spark,hourly,trip,a.start,a.end,a.batch)
        else:
            operation(spark,a.module,hourly,trip,a.start,a.end,a.batch)
    finally:
        spark.stop()

if __name__=='__main__':
    main()
