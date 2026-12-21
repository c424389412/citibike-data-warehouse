
# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

import argparse
from datetime import date, timedelta
from pathlib import Path

from pyspark.sql import functions as F
from common.spark_common import create_spark
from common.quality_checks import validate_metrics
from ads.hourly_validation import validate_hourly_pattern


SQL_DIR = Path(__file__).resolve().parents[2] / "sql" / "ads"

DAILY_TABLE = "bike_dw.ads_platform_daily"
PATTERN_TABLE = "bike_dw.ads_hourly_pattern"


def run_sql(spark, filename):
    return spark.sql(
        (SQL_DIR / filename).read_text(encoding="utf-8")
    )


def publish(df, table, keys):
    # 小规模ADS结果，写入前后进行完整记录比较
    df.write.format("parquet").mode("errorifexists").saveAsTable(table)

    saved = df.sparkSession.table(table).select(*df.columns)

    if (
        saved.exceptAll(df).limit(1).count()
        or df.exceptAll(saved).limit(1).count()
    ):
        raise ValueError(f"Published data mismatch: {table}")

    print(f"[SUCCESS] Published {table}")
    saved.orderBy(*keys).show(50, truncate=False)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", required=True, type=date.fromisoformat)
    parser.add_argument("--end", required=True, type=date.fromisoformat)
    args = parser.parse_args()

    start, end = args.start, args.end
    if start > end:
        parser.error("Start date must not exceed end date")

    days = [
        start + timedelta(days=i)
        for i in range((end - start).days + 1)
    ]

    spark = create_spark("citibike-ads-platform-overview")
    daily = pattern = None

    try:
        for table in [DAILY_TABLE, PATTERN_TABLE]:
            if spark.catalog.tableExists(table):
                raise FileExistsError(table)

        print("[STEP 1/5] Reading analysis inputs")

        trip = spark.table("bike_dw.dwd_trip_detail").where(
            F.to_date("started_at").between(start, end)
        )

        hourly = spark.table("bike_dw.dws_station_flow_1h").where(
            F.col("event_date").between(start, end)
        )

        station_daily = spark.table(
            "bike_dw.ads_station_demand_daily"
        ).where(F.col("event_date").between(start, end))

        quality = spark.table("bike_dw.dq_station_quality_1h").where(
            F.to_date("event_hour").between(start, end)
        )

        for name, df in [
            ("trip_input", trip),
            ("hourly_input", hourly),
            ("daily_input", station_daily),
            ("quality_input", quality)
        ]:
            df.createOrReplaceTempView(name)

        print("[STEP 2/5] Aggregating platform metrics")

        daily = run_sql(spark, "ads_platform_daily.sql").persist()
        pattern = run_sql(spark, "ads_hourly_pattern.sql").persist()

        print("[STEP 3/5] Validating platform daily")

        expected = hourly.selectExpr(
            "SUM(departures) AS departures",
            "SUM(arrivals) AS arrivals"
        ).first().asDict()

        expected["total_orders"] = trip.count()

        validate_metrics(
            df=daily,
            expressions=[
                "COUNT(*) AS days",
                "COUNT(DISTINCT event_date) AS unique_days",
                "SUM(total_orders) AS total_orders",
                "SUM(departures) AS departures",
                "SUM(arrivals) AS arrivals",
                """COUNT_IF(
                    departures IS NULL OR arrivals IS NULL
                    OR candidate_departures IS NULL
                    OR candidate_arrivals IS NULL
                    OR missing_departures IS NULL
                    OR missing_arrivals IS NULL
                    OR quality_repaired_arrivals IS NULL
                    OR total_orders <> candidate_departures
                    OR departures + missing_departures
                        <> candidate_departures
                    OR arrivals + missing_arrivals
                        <> candidate_arrivals
                    OR repaired_arrivals <> quality_repaired_arrivals
                    OR departures - arrivals <> net_outflow
                ) AS invalid_rows"""
            ],
            expected={
                **expected,
                "days": len(days),
                "unique_days": len(days),
                "invalid_rows": 0
            },
            stage="ADS platform daily"
        )

        print("[STEP 4/5] Validating hourly patterns")

        validate_hourly_pattern(pattern, start, end, expected, "ADS hourly pattern")

        print("[STEP 5/5] Publishing ADS tables")

        publish(daily, DAILY_TABLE, ["event_date"])
        publish(pattern, PATTERN_TABLE, ["day_type", "hour_of_day"])

        print("[SUCCESS] ADS platform overview completed")

    finally:
        for df in [daily, pattern]:
            if df is not None:
                df.unpersist()

        spark.stop()


if __name__ == "__main__":
    main()