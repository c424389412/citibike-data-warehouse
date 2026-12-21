
# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

from pathlib import Path

from pyspark.sql import functions as F

from common.spark_common import create_spark
from common.quality_checks import validate_metrics


PROJECT_ROOT = Path(__file__).resolve().parents[2]

SQL_PATH = (
    PROJECT_ROOT / "sql/dws/dws_station_flow_1h.sql"
)

EVENT_TABLE = "bike_dw.dwd_station_event"

DWS_TABLE = "bike_dw.dws_station_flow_1h"


def main():

    spark = create_spark(
        "citibike-dws-station-flow"
    )

    dws_df = None

    try:

        spark.conf.set("spark.sql.shuffle.partitions", "12")
        print("[OPT] DWS shuffle partitions=12")

        # 1. 读取正式DWD事件表
        print("[STEP 1/6] Reading DWD events")

        if spark.catalog.tableExists(DWS_TABLE):
            raise FileExistsError(DWS_TABLE)

        event_df = spark.table(EVENT_TABLE)

        # 2. 从DWD建立质量验收基准
        print("[STEP 2/6] Building expected metrics")

        source_metrics = event_df.selectExpr(

            "COUNT(*) AS total_events",

            """COUNT_IF(event_type = 'DEPARTURE')
               AS total_departures""",

            """COUNT_IF(event_type = 'ARRIVAL')
               AS total_arrivals""",

            """COUNT_IF(
                event_type = 'DEPARTURE'
                AND station_id_source = 'repaired_by_name'
            ) AS repaired_departures""",

            """COUNT_IF(
                event_type = 'ARRIVAL'
                AND station_id_source = 'repaired_by_name'
            ) AS repaired_arrivals""",

            """COUNT_IF(
                event_type = 'DEPARTURE'
                AND duration_anomaly_flag
            ) AS anomaly_departures""",

            """COUNT_IF(
                event_type = 'ARRIVAL'
                AND duration_anomaly_flag
            ) AS anomaly_arrivals"""

        ).first().asDict()

        if source_metrics["total_events"] == 0:
            raise ValueError("Empty DWD event table")

        if source_metrics["total_events"] != (
            source_metrics["total_departures"]
            + source_metrics["total_arrivals"]
        ):
            raise ValueError("Invalid source event types")

        expected = dict(source_metrics)

        expected["total_net_outflow"] = (
            expected["total_departures"]
            - expected["total_arrivals"]
        )

        expected["invalid_rows"] = 0

        print("[DQ] Expected metrics:", expected)

        # 3. 执行DWS聚合SQL
        print("[STEP 3/6] Aggregating station hours")

        event_df.createOrReplaceTempView(
            "dwd_station_event"
        )

        dws_df = spark.sql(
            SQL_PATH.read_text(encoding="utf-8")
        )

        print("[PLAN] DWS aggregation")

        dws_df.explain(mode="simple")

        dws_df.persist()

        # 4. 数据质量检查
        print("[STEP 4/6] Validating DWS metrics")

        expressions = [

            "COUNT(*) AS station_hours",

            """COUNT(DISTINCT station_id, event_hour)
               AS unique_station_hours""",

            """SUM(departures + arrivals)
               AS total_events""",

            "SUM(departures) AS total_departures",

            "SUM(arrivals) AS total_arrivals",

            "SUM(net_outflow) AS total_net_outflow",

            "SUM(repaired_departures) AS repaired_departures",

            "SUM(repaired_arrivals) AS repaired_arrivals",

            "SUM(anomaly_departures) AS anomaly_departures",

            "SUM(anomaly_arrivals) AS anomaly_arrivals",

            """SUM(
                departures
                - member_departures
                - casual_departures
            ) AS unclassified_departures""",

            """SUM(
                arrivals
                - member_arrivals
                - casual_arrivals
            ) AS unclassified_arrivals""",

            """COUNT_IF(
                station_id IS NULL
                OR TRIM(station_id) = ''
                OR event_hour IS NULL
                OR event_date IS NULL
                OR NOT (event_date <=> TO_DATE(event_hour))
                OR departures < 0
                OR arrivals < 0
                OR departures + arrivals <= 0
                OR net_outflow <> departures - arrivals
                OR repaired_departures > departures
                OR repaired_arrivals > arrivals
                OR anomaly_departures > departures
                OR anomaly_arrivals > arrivals
                OR member_departures + casual_departures
                   > departures
                OR member_arrivals + casual_arrivals
                   > arrivals
            ) AS invalid_rows"""
        ]

        summary = validate_metrics(
            df=dws_df,
            expressions=expressions,
            expected=expected,
            stage="DWS station flow"
        )

        if (
            summary["station_hours"]
            != summary["unique_station_hours"]
        ):
            raise ValueError("Duplicate station hours")

        print("[SAMPLE] DWS records")

        dws_df.show(10, truncate=False)

        # 5. 创建Hive分区表
        print("[STEP 5/6] Writing DWS table")

        (
            dws_df
            .repartition(4, "event_date")
            .write
            .format("parquet")
            .mode("errorifexists")
            .option("compression", "snappy")
            .partitionBy("event_date")
            .saveAsTable(DWS_TABLE)
        )

        # 6. 正式表回读校验
        print("[STEP 6/6] Validating published DWS")

        saved_df = spark.table(DWS_TABLE)

        saved_summary = (
            saved_df
            .selectExpr(*expressions)
            .first()
            .asDict()
        )

        if saved_summary != summary:
            raise ValueError(
                "Published DWS metrics mismatch"
            )

        print("[CHECK] Published metrics:", saved_summary)

        print("[SUCCESS] DWS station flow completed")

    finally:

        if dws_df is not None:
            dws_df.unpersist()

        spark.stop()


if __name__ == "__main__":
    main()