"""Read-only synthetic integration: no table or model writes."""
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from common.spark_common import create_spark
from common.time_axis import elapsed_hours, feature_splits, local_hour_counts
from forecast.feature_common import hour_grid, build_grid, build_features, validate_platform_hours
from ads.hourly_validation import validate_hourly_pattern
from pyspark.sql import functions as F


def main():
    spark=create_spark("stage4a1-time-axis-regression")
    try:
        for start,end,train,valid in [("2025-01-02","2025-01-30","2025-01-20","2025-01-25"),
                                      ("2025-03-01","2025-03-19","2025-03-10","2025-03-14"),
                                      ("2025-10-25","2025-11-12","2025-11-04","2025-11-08"),
                                      ("2025-12-24","2026-01-12","2026-01-03","2026-01-07")]:
            source=hour_grid(spark,start,end).withColumn("station_id",F.lit("test"))
            for c in ("departures","arrivals","repaired_departures","repaired_arrivals","anomaly_departures","anomaly_arrivals"):
                source=source.withColumn(c,F.lit(1 if c in ("departures","arrivals") else 0))
            source=source.withColumn("event_date",F.to_date("event_hour"))
            validate_platform_hours(spark,source,start,end)
            scope=source.select("station_id").distinct()
            grid=build_grid(spark,source,scope,start,end)
            assert grid.count()==elapsed_hours(start,end)
            features=build_features(grid,train,valid)
            assert {r.dataset:r['count'] for r in features.groupBy("dataset").count().collect()}==feature_splits(start,end,train,valid,1)
            assert not features.where("departures_lag_168h <> 1").count()
            pattern=source.groupBy("event_date",F.hour("event_hour").alias("hour_of_day")).agg(F.sum("departures").alias("d"),F.sum("arrivals").alias("a")).withColumn("day_type",F.when(F.dayofweek("event_date").isin(1,7),"weekend").otherwise("weekday")).groupBy("day_type","hour_of_day").agg(F.count("*").alias("observed_days"),F.sum("d").alias("total_departures"),F.sum("a").alias("total_arrivals"))
            validate_hourly_pattern(pattern,start,end,{"departures":elapsed_hours(start,end),"arrivals":elapsed_hours(start,end)},"Synthetic ADS")
            print("[SUCCESS] calendar range",start,end,flush=True)
        print("[SUCCESS] Stage 4A1 synthetic Spark regression passed",flush=True)
    finally:
        spark.stop()

if __name__=="__main__": main()
