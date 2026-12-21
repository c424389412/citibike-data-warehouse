
# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

from pathlib import Path

from common.spark_common import create_spark
from common.quality_checks import validate_metrics


PROJECT_ROOT = Path(__file__).resolve().parents[2]
SQL_PATH = PROJECT_ROOT / "sql/ads/ads_station_demand_daily.sql"

SOURCE_TABLE = "bike_dw.dws_station_flow_1h"
TARGET_TABLE = "bike_dw.ads_station_demand_daily"

FLOW_COLUMNS = [
    "departures", "arrivals", "net_outflow",
    "member_departures", "casual_departures",
    "member_arrivals", "casual_arrivals",
    "repaired_departures", "repaired_arrivals",
    "anomaly_departures", "anomaly_arrivals"
]


def main():
    spark = create_spark("citibike-ads-station-daily")
    daily = None

    try:
        # 1. 读取DWS并建立验收基准
        print("[STEP 1/4] Reading DWS")

        if spark.catalog.tableExists(TARGET_TABLE):
            raise FileExistsError(TARGET_TABLE)

        source = spark.table(SOURCE_TABLE)

        totals = [f"SUM({c}) AS {c}" for c in FLOW_COLUMNS]

        expected = source.selectExpr(
            *totals,
            "COUNT(*) AS observed_event_hours"
        ).first().asDict()

        if expected["observed_event_hours"] == 0:
            raise ValueError("Empty DWS table")

        # 2. 执行日级业务聚合
        print("[STEP 2/4] Aggregating station days")

        source.createOrReplaceTempView("dws_station_flow_1h")
        daily = spark.sql(SQL_PATH.read_text(encoding="utf-8"))
        daily.persist()

        # 3. 校验日级汇总及业务粒度
        print("[STEP 3/4] Validating daily metrics")

        expressions = [
            *totals,
            "SUM(observed_event_hours) AS observed_event_hours",
            "COUNT(*) AS station_days",
            """COUNT(DISTINCT station_id, event_date)
               AS unique_station_days""",
            "MIN(event_date) AS min_date",
            "MAX(event_date) AS max_date",
            """COUNT_IF(
                station_id IS NULL
                OR TRIM(station_id) = ''
                OR event_date IS NULL
                OR gross_flow <= 0
                OR gross_flow <> departures + arrivals
                OR net_outflow <> departures - arrivals
                OR imbalance_ratio NOT BETWEEN 0 AND 1
                OR peak_hourly_departures > departures
                OR peak_hourly_arrivals > arrivals
                OR observed_event_hours <= 0
            ) AS invalid_rows"""
        ]

        summary = validate_metrics(
            df=daily,
            expressions=expressions,
            expected={**expected, "invalid_rows": 0},
            stage="ADS station daily"
        )

        if summary["station_days"] != summary["unique_station_days"]:
            raise ValueError("Duplicate station days")

        print("[SAMPLE] Top daily departure records")
        daily.orderBy(
            "departures", ascending=False
        ).select(
            "station_id", "event_date", "departures",
            "arrivals", "net_outflow", "imbalance_ratio",
            "peak_hourly_departures", "repaired_arrivals"
        ).show(10, truncate=False)

        # 4. 发布并回读对账
        print("[STEP 4/4] Writing ADS table")

        daily.repartition(4, "event_date").write \
            .format("parquet") \
            .mode("errorifexists") \
            .partitionBy("event_date") \
            .saveAsTable(TARGET_TABLE)

        actual = spark.table(TARGET_TABLE).selectExpr(
            *expressions
        ).first().asDict()

        if actual != summary:
            raise ValueError("Published ADS metrics mismatch")

        print("[CHECK] Published metrics:", actual)
        print("[SUCCESS] ADS station daily completed")

    finally:
        if daily is not None:
            daily.unpersist()

        spark.stop()


if __name__ == "__main__":
    main()