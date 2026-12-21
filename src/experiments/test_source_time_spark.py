"""Synthetic source timestamp validation; never writes Hive tables."""
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from common.spark_common import create_spark
from common.source_time import validate_source_times, parsed_source

def main():
    spark=create_spark('stage4-source-time-regression')
    try:
        def check(value):
            df=spark.createDataFrame([(value,value)],['started_at','ended_at'])
            validate_source_times(df,'synthetic')
        for good in ['2025-01-09 01:30:00.123','2025-03-09 01:59:59','2025-03-09 03:00:00','2025-11-02 02:30:00','2025-11-02 01:30:00-04:00','2025-11-02T01:30:00.123456-05:00']:
            check(good)
        for bad in ['2025-03-09 02:30:00','2025-11-02 01:30:00','2025-11-02 01:30:00-06:00','2025-03-09 02:30:00-05:00']:
            try:check(bad)
            except ValueError: pass
            else:raise AssertionError('Ambiguous/nonexistent timestamp was accepted: '+bad)
        from pyspark.sql import functions as F
        rows=spark.createDataFrame([('2025-11-02 01:30:00-04:00',),('2025-11-02 01:30:00-05:00',)],['ts'])
        hours=rows.select((F.floor(parsed_source('ts').cast('long')/3600)*3600).alias('hour')).orderBy('hour').collect()
        assert hours[1][0]-hours[0][0]==3600
        # Exercise production DWD SQL, not only the parser.
        raw=rows.select(F.col('ts').alias('started_at'),F.col('ts').alias('ended_at'))
        for c in ('ride_id','rideable_type','start_station_id','end_station_id','start_station_name','end_station_name','start_lat','start_lng','end_lat','end_lng','member_casual','source_month','source_csv'):
            raw=raw.withColumn(c,F.lit('1'))
        raw.createOrReplaceTempView('ods_trip')
        sql=(Path(__file__).resolve().parents[2]/'sql/dwd/dwd_trip_detail.sql').read_text()
        stamps=spark.sql(sql).select(F.col('started_at').cast('long').alias('t')).orderBy('t').collect()
        assert stamps[1].t-stamps[0].t==3600
        print('[SUCCESS] Source time ambiguity regression passed')
    finally:spark.stop()
if __name__=='__main__':main()
