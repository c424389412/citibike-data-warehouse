
# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

import argparse
import re
from pathlib import Path

from pyspark.sql import functions as F

from common.spark_common import create_spark


PROJECT_ROOT = Path(__file__).resolve().parents[2]

DWD_TABLE = "bike_dw.dwd_trip_detail"

SQL_PATH = (
    PROJECT_ROOT / "sql/dwd/dq_trip_profile.sql"
)


def main():

    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)

    args = parser.parse_args()
    month = args.month

    if not re.fullmatch(r"\d{4}(0[1-9]|1[0-2])", month):
        parser.error("month 必须为 YYYYMM 格式")

    spark = create_spark("citibike-dq-trip-profile")

    try:

        # 1. 读取正式DWD月份分区
        print(f"[STEP 1/5] Reading DWD: {month}")

        trip_df = (
            spark.table(DWD_TABLE)
            .where(F.col("source_month") == month)
        )

        trip_df.createOrReplaceTempView(
            "dq_trip_input"
        )

        # 2. 异常总体及交集分析
        print("[STEP 2/5] Anomaly summary")

        summary_df = spark.sql(
            SQL_PATH.read_text(encoding="utf-8")
        )

        metrics = summary_df.first().asDict()

        if metrics["total_orders"] == 0:
            raise ValueError(
                f"Empty DWD partition: {month}"
            )

        for name, value in metrics.items():
            print(f"[DQ] {name}: {value}")

        anomaly_rate = (
            metrics["anomaly_orders"]
            / metrics["total_orders"]
        )

        print(
            f"[DQ] anomaly_rate: "
            f"{anomaly_rate:.4%}"
        )

        # 3. 构造异常订单视图
        print("[STEP 3/5] Extracting anomalies")

        anomalies = trip_df.where(
            F.col("start_station_missing")
            | F.col("end_station_missing")
            | F.col("duration_anomaly_flag")
        )

        anomalies.createOrReplaceTempView(
            "dq_anomaly_orders"
        )

        # 4. 站点信息完整性分析
        print("[STEP 4/5] Missing station profile")

        spark.sql("""
            WITH missing_events AS (

                SELECT
                    'departure' AS event_type,
                    start_station_name AS station_name,
                    start_lat AS lat,
                    start_lng AS lng
                FROM dq_anomaly_orders
                WHERE start_station_missing

                UNION ALL

                SELECT
                    'arrival' AS event_type,
                    end_station_name AS station_name,
                    end_lat AS lat,
                    end_lng AS lng
                FROM dq_anomaly_orders
                WHERE end_station_missing
            ),

            classified AS (

                SELECT
                    event_type,

                    CASE
                        WHEN station_name IS NOT NULL
                         AND TRIM(station_name) <> ''
                        THEN TRUE
                        ELSE FALSE
                    END AS has_name,

                    CASE
                        WHEN lat IS NOT NULL
                         AND lng IS NOT NULL
                         AND lat BETWEEN -90 AND 90
                         AND lng BETWEEN -180 AND 180
                         AND NOT ISNAN(lat)
                         AND NOT ISNAN(lng)
                        THEN TRUE
                        ELSE FALSE
                    END AS has_coordinates

                FROM missing_events
            )

            SELECT
                event_type,
                has_name,
                has_coordinates,
                COUNT(*) AS missing_events

            FROM classified

            GROUP BY
                event_type,
                has_name,
                has_coordinates

            ORDER BY
                event_type,
                has_name DESC,
                has_coordinates DESC

        """).show(truncate=False)

        # 5. 时长异常分布及样本分析
        print("[STEP 5/5] Duration anomaly profile")

        spark.sql("""
            SELECT
                CASE
                    WHEN duration_seconds < 0
                    THEN 'negative'

                    WHEN duration_seconds > 86400
                    THEN 'over_24h'

                    ELSE 'other'
                END AS duration_type,

                rideable_type,
                member_casual,

                COUNT(*) AS order_count,

                MIN(duration_seconds)
                    AS min_seconds,

                MAX(duration_seconds)
                    AS max_seconds

            FROM dq_anomaly_orders

            WHERE duration_anomaly_flag

            GROUP BY
                CASE
                    WHEN duration_seconds < 0
                    THEN 'negative'

                    WHEN duration_seconds > 86400
                    THEN 'over_24h'

                    ELSE 'other'
                END,
                rideable_type,
                member_casual

            ORDER BY duration_type, order_count DESC

        """).show(50, truncate=False)

        print("[SAMPLE] Extreme duration orders")

        (
            anomalies
            .where(F.col("duration_anomaly_flag"))
            .select(
                "ride_id",
                "started_at",
                "ended_at",
                "duration_seconds",
                "start_station_id",
                "end_station_id"
            )
            .orderBy(
                F.abs(
                    F.col("duration_seconds")
                ).desc()
            )
            .show(10, truncate=False)
        )

        print("[SUCCESS] Data quality profile completed")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()