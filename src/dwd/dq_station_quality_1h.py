
# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

import argparse
import re

from pyspark.sql import functions as F

from common.spark_common import create_spark
from dwd.build_dim_station import write_partition


OUTPUT_TABLE = "bike_dw.dq_station_quality_1h"

POLICY_VERSION = "v1.0"

WARNING_RATE = 0.005
CRITICAL_RATE = 0.01


def main():

    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)
    args = parser.parse_args()

    month = args.month

    if not re.fullmatch(
        r"\d{4}(0[1-9]|1[0-2])", month
    ):
        parser.error("Invalid month")

    spark = create_spark(
        "citibike-dq-station-quality-1h"
    )

    quality = None

    try:

        # 1. 读取数据治理结果
        print("[STEP 1/5] Reading governance inputs")

        trip = (
            spark.table("bike_dw.dwd_trip_detail")
            .where(F.col("source_month") == month)
        )

        approved = (
            spark.table("bike_dw.dq_station_repair")
            .where(
                (F.col("source_month") == month)
                & (
                    F.col("repair_status")
                    == "repaired_by_name"
                )
            )
            .select(
                "source_month",
                "ride_id",
                "event_type",
                "repaired_station_id"
            )
        )

        monthly = (
            spark.table("bike_dw.dq_trip_audit_monthly")
            .where(F.col("source_month") == month)
        )

        # 2. 订单转换为端点
        print("[STEP 2/5] Generating endpoints")

        departure = F.struct(

            F.lit("departure")
             .alias("event_type"),

            F.col("started_at")
             .alias("event_time"),

            F.col("start_station_missing")
             .alias("original_missing")
        )

        arrival = F.struct(

            F.lit("arrival")
             .alias("event_type"),

            F.col("ended_at")
             .alias("event_time"),

            F.col("end_station_missing")
             .alias("original_missing")
        )

        events = (
            trip.select(
                "source_month",
                "ride_id",
                F.explode(
                    F.array(departure, arrival)
                ).alias("event")
            )
            .select(
                "source_month",
                "ride_id",
                "event.*"
            )
        )

        governed = (
            events.join(
                F.broadcast(approved),

                [
                    "source_month",
                    "ride_id",
                    "event_type"
                ],

                "left"
            )
            .withColumn(
                "is_repaired",

                F.col("original_missing")
                & F.col("repaired_station_id").isNotNull()
            )
            .withColumn(
                "missing_after_flag",

                F.col("original_missing")
                & ~F.col("is_repaired")
            )
            .withColumn(
                "event_hour",

                F.timestamp_seconds(
                    (F.floor(F.col("event_time").cast("long") / 3600) * 3600).cast("long")
                )
            )
        )

        # 3. 小时级数据质量聚合
        print("[STEP 3/5] Aggregating hourly quality")

        quality = (
            governed.groupBy(
                "source_month",
                "event_hour",
                "event_type"
            )
            .agg(
                F.count("*")
                 .alias("total_events"),

                F.count_if("original_missing")
                 .alias("missing_before"),

                F.count_if("is_repaired")
                 .alias("repaired_events"),

                F.count_if("missing_after_flag")
                 .alias("missing_after")
            )
            .withColumn(
                "valid_after",

                F.col("total_events")
                - F.col("missing_after")
            )
            .withColumn(
                "missing_rate_before",

                F.col("missing_before")
                / F.col("total_events")
            )
            .withColumn(
                "missing_rate_after",

                F.col("missing_after")
                / F.col("total_events")
            )
            .withColumn(
                "quality_flag",

                F.when(
                    F.col("missing_rate_after")
                    >= CRITICAL_RATE,

                    "CRITICAL"
                )
                .when(
                    F.col("missing_rate_after")
                    >= WARNING_RATE,

                    "WARNING"
                )
                .otherwise("GOOD")
            )
            .withColumn(
                "policy_version",
                F.lit(POLICY_VERSION)
            )
            .withColumn(
                "processed_at",
                F.current_timestamp()
            )
            .persist()
        )

        quality_rows = quality.count()

        if quality_rows == 0:
            raise ValueError("Empty hourly quality")

        print(f"[DQ] Hourly quality rows: {quality_rows}")

        # 4. 与月度质量审计对账
        print("[STEP 4/5] Reconciling monthly audit")

        metrics = [
            "total_events",
            "missing_before",
            "repaired_events",
            "missing_after",
            "valid_after"
        ]

        hourly_totals = (
            quality.groupBy("event_type")
            .agg(
                *[
                    F.sum(c).alias(c)
                    for c in metrics
                ]
            )
        )

        actual = {
            r["event_type"]: r.asDict()

            for r in hourly_totals.collect()
        }

        expected_rows = (
            monthly.select(
                "event_type", *metrics
            ).collect()
        )

        expected = {
            r["event_type"]: r.asDict()
            for r in expected_rows
        }

        if (
            len(expected_rows) != 2
            or set(expected) != {"departure", "arrival"}
            or actual != expected
        ):
            raise ValueError(
                "Monthly quality reconciliation failed"
            )

        invalid_hours = quality.where(

            F.col("event_hour").isNull()

            | (
                F.col("missing_before")
                - F.col("repaired_events")
                != F.col("missing_after")
            )

            | (
                F.col("valid_after")
                + F.col("missing_after")
                != F.col("total_events")
            )
        ).count()

        if invalid_hours != 0:
            raise ValueError(
                "Invalid hourly quality records"
            )

        print("[CHECK] Monthly reconciliation passed")

        print("[DQ] Quality level distribution")

        (
            quality.groupBy(
                "event_type",
                "quality_flag"
            )
            .count()
            .orderBy(
                "event_type",
                "quality_flag"
            )
            .show(truncate=False)
        )

        print("[DQ] Worst hours by missing rate")

        (
            quality.select(
                "event_hour",
                "event_type",
                "total_events",
                "missing_after",
                F.round(
                    F.col("missing_rate_after") * 100,
                    4
                ).alias("missing_rate_pct"),
                "quality_flag"
            )
            .orderBy(
                F.col("missing_rate_after").desc()
                if "missing_rate_after" in [
                    "event_hour",
                    "event_type",
                    "total_events",
                    "missing_after",
                    "missing_rate_pct",
                    "quality_flag"
                ]
                else F.col("missing_rate_pct").desc(),
                F.col("total_events").desc()
            )
            .show(20, truncate=False)
        )

        print("[DQ] Hours with most missing endpoints")

        (
            quality.select(
                "event_hour",
                "event_type",
                "total_events",
                "missing_after",
                "missing_rate_after",
                "quality_flag"
            )
            .orderBy(
                F.col("missing_after").desc(),
                F.col("missing_rate_after").desc()
            )
            .show(20, truncate=False)
        )

        # 5. 写入Hive质量监控表
        print("[STEP 5/5] Writing hourly quality table")

        write_partition(
            spark,
            quality,
            OUTPUT_TABLE,
            month
        )

        actual_rows = (
            spark.table(OUTPUT_TABLE)
            .where(F.col("source_month") == month)
            .count()
        )

        if actual_rows != quality_rows:
            raise ValueError(
                "Published quality row count mismatch"
            )

        print(f"[CHECK] Published rows: {actual_rows}")

        print("[SUCCESS] Hourly quality completed")

    finally:

        if quality is not None:
            quality.unpersist()

        spark.stop()


if __name__ == "__main__":
    main()