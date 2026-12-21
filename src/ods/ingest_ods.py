
# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

import argparse
import re
from pathlib import Path

from pyspark.sql import functions as F

from common.spark_common import create_spark
from common.zip_utils import REQUIRED


PROJECT_ROOT = Path(__file__).resolve().parents[2]

ODS_TABLE = "bike_dw.ods_trip_raw"

ODS_COLUMNS = [
    "ride_id",
    "rideable_type",
    "started_at",
    "ended_at",
    "start_station_name",
    "start_station_id",
    "end_station_name",
    "end_station_id",
    "start_lat",
    "start_lng",
    "end_lat",
    "end_lng",
    "member_casual",
    "source_csv"
]


def main():

    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)
    args = parser.parse_args()

    month = args.month

    if not re.fullmatch(r"\d{4}(0[1-9]|1[0-2])", month):
        parser.error("month 必须为 YYYYMM 格式")

    raw_path = (
        f"hdfs://hadoop01:9000"
        f"/bike-dw/raw/citibike/{month}/*.csv"
    )

    spark = create_spark("citibike-ods-ingest")

    try:
        # 1. 执行建库建表SQL
        ddl_path = PROJECT_ROOT / "sql/ods/ods_trip_raw.sql"

        ddl = ddl_path.read_text(encoding="utf-8")

        for statement in ddl.split(";"):
            if statement.strip():
                spark.sql(statement)

        # 2. 读取HDFS原始CSV
        raw_df = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "false")
            .option("enforceSchema", "false")
            .option("mode", "FAILFAST")
            .csv(raw_path)
        )

        # 3. 检查必要字段
        missing = sorted(REQUIRED - set(raw_df.columns))

        if missing:
            raise ValueError(
                f"Missing required columns: {missing}"
            )

        # 4. 添加数据来源字段
        ods_df = (
            raw_df
            .withColumn("source_month", F.lit(month))
            .withColumn(
                "source_csv",
                F.regexp_extract(
                    F.input_file_name(),
                    r"([^/]+)$",
                    1
                )
            )
        )

        # 5. 创建临时视图
        ods_df.createOrReplaceTempView("ods_input")

        # 6. 覆盖指定月份分区
        columns = ", ".join(ODS_COLUMNS)

        spark.conf.set(
            "spark.sql.sources.partitionOverwriteMode",
            "STATIC"
        )

        spark.sql(f"""
            INSERT OVERWRITE TABLE {ODS_TABLE}
            PARTITION (source_month = '{month}')
            SELECT {columns}
            FROM ods_input
        """)

        # 7. 验收写入结果
        print(f"=== ODS {month} ===")

        spark.sql(f"""
            SELECT
                source_month,
                source_csv,
                COUNT(*) AS row_count
            FROM {ODS_TABLE}
            WHERE source_month = '{month}'
            GROUP BY source_month, source_csv
            ORDER BY source_csv
        """).show(truncate=False)

        spark.sql(f"""
            SELECT COUNT(*) AS total_rows
            FROM {ODS_TABLE}
            WHERE source_month = '{month}'
        """).show()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()