
# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

import argparse
import re
from pathlib import Path

from pyspark.sql import functions as F

from common.spark_common import create_spark
from common.quality_checks import validate_metrics


PROJECT_ROOT = Path(__file__).resolve().parents[2]

SQL_PATH = PROJECT_ROOT / "sql/dwd/dwd_trip_detail.sql"

ODS_TABLE = "bike_dw.ods_trip_raw"

STAGING_ROOT = (
    "hdfs://hadoop01:9000"
    "/bike-dw/warehouse/_staging"
)


def main():

    # 1. 接收业务参数
    parser = argparse.ArgumentParser()

    parser.add_argument("--month", required=True)

    parser.add_argument(
        "--validate-only",
        action="store_true",
        help="只验证，不写入Staging"
    )

    args = parser.parse_args()
    month = args.month

    if not re.fullmatch(r"\d{4}(0[1-9]|1[0-2])", month):
        parser.error("month 必须为 YYYYMM 格式")

    staging_path = (
        f"{STAGING_ROOT}/dwd_trip_detail_{month}"
    )

    spark = create_spark("citibike-dwd-trip-detail")

    try:

        # 2. 读取ODS月份分区
        print(f"[STEP 1/6] Reading ODS: {month}")

        ods_df = (
            spark.table(ODS_TABLE)
            .where(F.col("source_month") == month)
        )

        expected_rows = ods_df.count()

        if expected_rows == 0:
            raise ValueError(f"Empty ODS partition: {month}")

        print(f"[CHECK] ODS rows: {expected_rows}")

        ods_df.createOrReplaceTempView("ods_trip")

        # 3. 检查坐标能否转换为DOUBLE
        print("[STEP 2/6] Checking coordinates")

        coord_columns = [
            "start_lat",
            "start_lng",
            "end_lat",
            "end_lng"
        ]

        coord_check = ods_df.selectExpr(
            *[
                f"""
                COUNT_IF(
                    {col} IS NOT NULL
                    AND TRIM({col}) <> ''
                    AND TRY_CAST({col} AS DOUBLE) IS NULL
                ) AS invalid_{col}
                """
                for col in coord_columns
            ]
        ).first().asDict()

        print("[CHECK] Coordinates:", coord_check)

        if any(v > 0 for v in coord_check.values()):
            raise ValueError("Coordinate validation failed")

        from common.source_time import validate_source_times
        validate_source_times(ods_df, month)

        # 4. 执行业务SQL
        print("[STEP 3/6] Building DWD transformations")

        sql_text = SQL_PATH.read_text(encoding="utf-8")

        dwd_df = spark.sql(sql_text)

        dwd_partitioned = dwd_df.withColumn(
            "start_date",
            F.to_date("started_at")
        )

        # 5. 数据质量检查
        print("[STEP 4/6] Validating DWD metrics")

        check = validate_metrics(
            df=dwd_partitioned,

            expressions=[
                "COUNT(*) AS total_rows",

                "COUNT(DISTINCT ride_id) AS unique_ride_ids",

                """COUNT_IF(
                    ride_id IS NULL OR TRIM(ride_id) = ''
                ) AS missing_ride_ids""",

                """COUNT_IF(
                    started_at IS NULL OR ended_at IS NULL
                ) AS invalid_timestamps""",

                "COUNT_IF(start_date IS NULL) AS null_dates",

                f"""COUNT_IF(
                    source_month IS NULL
                    OR source_month <> '{month}'
                ) AS wrong_source_month""",

                """COUNT_IF(start_station_missing)
                    AS missing_start_count""",

                """COUNT_IF(end_station_missing)
                    AS missing_end_count""",

                """COUNT_IF(duration_anomaly_flag)
                    AS duration_anomaly_count"""
            ],

            expected={
                "total_rows": expected_rows,
                "unique_ride_ids": expected_rows,
                "missing_ride_ids": 0,
                "invalid_timestamps": 0,
                "null_dates": 0,
                "wrong_source_month": 0
            },

            stage=f"DWD trip detail {month}"
        )

        if args.validate_only:
            print("[SUCCESS] Validation completed")
            print("[SKIP] Staging write")
            return

        # 6. 写入HDFS Staging
        print("[STEP 5/6] Writing HDFS Staging")
        print(f"[PATH] {staging_path}")

        (
            dwd_partitioned.write
            .mode("errorifexists")
            .option("compression", "snappy")
            .partitionBy("source_month")
            .parquet(staging_path)
        )

        # 7. 回读并检查Staging数据
        print("[STEP 6/6] Reading Staging for validation")

        staging_df = spark.read.parquet(staging_path)

        staging_rows = staging_df.count()

        if staging_rows != check["total_rows"]:
            raise ValueError("Staging row count mismatch")

        if (
            staging_df.schema["source_month"]
            .dataType.simpleString() != "string"
        ):
            raise ValueError("source_month type mismatch")

        print(f"[CHECK] Staging rows: {staging_rows}")
        print("[SUCCESS] DWD trip staging validation passed")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()