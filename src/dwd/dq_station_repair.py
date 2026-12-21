
# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

import argparse
import re

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common.spark_common import create_spark
from common.cache import keep_cached
from dwd.build_dim_station import write_partition


REPAIR_TABLE = "bike_dw.dq_station_repair"

RULE_VERSION = "v1.0"

MIN_OBSERVATIONS = 10

MAX_DISTANCE_M = 30.0

MIN_DISTANCE_GAP_M = 15.0


def normalize_name(column):

    return F.lower(
        F.regexp_replace(
            F.trim(column),
            r"\s+",
            " "
        )
    )


def valid_coordinates(lat, lng):

    return F.coalesce(
        lat.isNotNull()
        & lng.isNotNull()
        & lat.between(-90, 90)
        & lng.between(-180, 180)
        & ~F.isnan(lat)
        & ~F.isnan(lng),

        F.lit(False)
    )


def haversine(lat1, lng1, lat2, lng2):

    phi1 = F.radians(lat1)
    phi2 = F.radians(lat2)

    delta_phi = phi2 - phi1

    delta_lambda = (
        F.radians(lng2)
        - F.radians(lng1)
    )

    a = (
        F.pow(F.sin(delta_phi / 2), 2)
        + F.cos(phi1)
        * F.cos(phi2)
        * F.pow(F.sin(delta_lambda / 2), 2)
    )

    # 避免浮点误差使asin输入超出定义域
    a = F.least(
        F.lit(1.0),
        F.greatest(F.lit(0.0), a)
    )

    return (
        F.lit(2.0 * 6371000)
        * F.asin(F.sqrt(a))
    )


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
        "citibike-dq-station-repair"
    )

    cached = []

    def keep(df):
        return keep_cached(df, cached)

    try:

        # 1. 读取事实表及维表
        print("[STEP 1/6] Reading input tables")

        trip = (
            spark.table("bike_dw.dwd_trip_detail")
            .where(F.col("source_month") == month)
        )

        mapping = (
            spark.table("bike_dw.dim_station_name_map")
            .where(F.col("source_month") == month)
        )

        station = (
            spark.table("bike_dw.dim_station_monthly")
            .where(F.col("source_month") == month)
        )

        if mapping.count() == 0 or station.count() == 0:
            raise ValueError("Station dimensions are empty")

        # 2. 提取缺失站点事件
        print("[STEP 2/6] Extracting missing events")

        def extract(prefix, event_type, time_col):

            return (
                trip
                .where(F.col(f"{prefix}_station_missing"))
                .select(
                    "ride_id",

                    F.lit(event_type)
                     .alias("event_type"),

                    F.col(time_col)
                     .alias("event_time"),

                    F.col(f"{prefix}_station_id")
                     .alias("original_station_id"),

                    F.col(f"{prefix}_station_name")
                     .alias("original_station_name"),

                    F.col(f"{prefix}_lat")
                     .alias("lat"),

                    F.col(f"{prefix}_lng")
                     .alias("lng"),

                    "duration_anomaly_flag",

                    "source_month"
                )
            )

        missing = keep(
            extract(
                "start", "departure", "started_at"
            )
            .unionByName(
                extract(
                    "end", "arrival", "ended_at"
                )
            )
            .withColumn(
                "normalized_name",
                normalize_name(
                    F.col("original_station_name")
                )
            )
            .withColumn(
                "has_name",
                F.coalesce(
                    F.col("normalized_name") != "",
                    F.lit(False)
                )
            )
            .withColumn(
                "has_coordinates",
                valid_coordinates(
                    F.col("lat"),
                    F.col("lng")
                )
            )
        )

        expected = missing.count()

        print(f"[DQ] Missing events: {expected}")

        if expected == 0:
            print("[CHECK] No missing station events")

        # 3. 建立名称索引
        print("[STEP 3/6] Matching station names")

        name_index = (
            mapping
            .groupBy("normalized_name")
            .agg(
                F.countDistinct("station_id")
                 .alias("name_candidate_count"),

                F.sort_array(
                    F.collect_set("station_id")
                ).alias("name_candidate_ids"),

                F.sum("observation_count")
                 .alias("name_observation_count"),

                F.min("first_seen")
                 .alias("name_first_seen"),

                F.max("last_seen")
                 .alias("name_last_seen")
            )
        )

        named = keep(
            missing.join(
                F.broadcast(name_index),
                "normalized_name",
                "left"
            )
            .withColumn(
                "name_candidate_count",

                F.coalesce(
                    F.col("name_candidate_count"),
                    F.lit(0)
                )
            )
        )

        # 4. 坐标候选匹配
        print("[STEP 4/6] Matching spatial candidates")

        spatial_input = keep(
            missing
            .where(
                ~F.col("has_name")
                & F.col("has_coordinates")
            )
            .select(
                "ride_id",
                "event_type",
                "lat",
                "lng"
            )
        )

        spatial_count = spatial_input.count()

        print(
            f"[DQ] Spatial input events: "
            f"{spatial_count}"
        )

        station_coords = (
            station
            .where(
                valid_coordinates(
                    F.col("latitude"),
                    F.col("longitude")
                )
            )
            .select(
                F.col("station_id")
                 .alias("spatial_station_id"),

                F.col("latitude")
                 .alias("station_lat"),

                F.col("longitude")
                 .alias("station_lng")
            )
        )

        distances = (
            spatial_input
            .crossJoin(
                F.broadcast(station_coords)
            )
            .withColumn(
                "distance_m",
                haversine(
                    F.col("lat"),
                    F.col("lng"),
                    F.col("station_lat"),
                    F.col("station_lng")
                )
            )
        )

        rank_window = (
            Window
            .partitionBy("ride_id", "event_type")
            .orderBy(
                F.col("distance_m").asc(),
                F.col("spatial_station_id").asc()
            )
        )

        ranked = (
            distances
            .withColumn(
                "rn",
                F.row_number().over(rank_window)
            )
            .withColumn(
                "second_distance_m",

                F.lead("distance_m", 1)
                 .over(rank_window)
            )
        )

        nearest = keep(
            ranked
            .where(F.col("rn") == 1)
            .select(
                "ride_id",
                "event_type",
                "spatial_station_id",

                F.col("distance_m")
                 .alias("nearest_distance_m"),

                "second_distance_m",

                (
                    F.col("second_distance_m")
                    - F.col("distance_m")
                ).alias("distance_gap_m")
            )
        )

        nearest.show(20, truncate=False)

        print("[PLAN] Spatial matching")
        distances.explain(mode="simple")

        # 5. 生成修复决策
        print("[STEP 5/6] Building repair decisions")

        result = named.join(
            nearest,
            ["ride_id", "event_type"],
            "left"
        )

        time_supported = F.coalesce(
            F.col("event_time").between(
                F.col("name_first_seen"),
                F.col("name_last_seen")
            ),
            F.lit(False)
        )

        name_approved = (
            F.col("has_name")
            & (F.col("name_candidate_count") == 1)
            & (
                F.col("name_observation_count")
                >= MIN_OBSERVATIONS
            )
            & time_supported
        )

        spatial_supported = (
            (
                F.col("nearest_distance_m")
                <= MAX_DISTANCE_M
            )
            & (
                F.col("distance_gap_m")
                >= MIN_DISTANCE_GAP_M
            )
        )

        result = keep(
            result
            .withColumn(
                "repair_status",

                F.when(
                    name_approved,
                    "repaired_by_name"
                )
                .when(
                    F.col("has_name")
                    & (F.col("name_candidate_count") > 1),

                    "ambiguous_name"
                )
                .when(
                    F.col("has_name")
                    & (F.col("name_candidate_count") == 0),

                    "name_no_match"
                )
                .when(
                    F.col("has_name"),

                    "insufficient_name_evidence"
                )
                .when(
                    F.col("has_coordinates")
                    & spatial_supported,

                    "spatial_candidate_review"
                )
                .when(
                    F.col("has_coordinates"),

                    "insufficient_spatial_evidence"
                )
                .otherwise(
                    "no_repair_evidence"
                )
            )
            .withColumn(
                "repaired_station_id",

                F.when(
                    F.col("repair_status")
                    == "repaired_by_name",

                    F.element_at(
                        "name_candidate_ids", 1
                    )
                )
                .otherwise(
                    F.lit(None).cast("string")
                )
            )
            .withColumn(
                "rule_version",
                F.lit(RULE_VERSION)
            )
            .withColumn(
                "processed_at",
                F.current_timestamp()
            )
        )

        # 6. 审计、写入及回读验证
        print("[STEP 6/6] Validating and writing audit")

        result.groupBy(
            "event_type",
            "repair_status"
        ).count().orderBy(
            "event_type",
            "repair_status"
        ).show(50, truncate=False)

        metrics = result.selectExpr(
            "COUNT(*) AS total_events",

            """COUNT(DISTINCT ride_id, event_type)
               AS unique_events""",

            """COUNT_IF(repaired_station_id IS NOT NULL)
               AS repaired_events""",

            """COUNT_IF(repaired_station_id IS NULL)
               AS unresolved_events"""
        ).first().asDict()

        print("[DQ] Repair metrics:", metrics)

        if (
            metrics["total_events"] != expected
            or metrics["unique_events"] != expected
        ):
            raise ValueError(
                "Repair decision grain mismatch"
            )

        if (
            metrics["repaired_events"]
            + metrics["unresolved_events"]
            != expected
        ):
            raise ValueError(
                "Repair count reconciliation failed"
            )

        write_partition(
            spark,
            result,
            REPAIR_TABLE,
            month
        )

        actual = (
            spark.table(REPAIR_TABLE)
            .where(F.col("source_month") == month)
            .count()
        )

        if actual != expected:
            raise ValueError(
                "Published audit count mismatch"
            )

        print(
            f"[CHECK] Published audit rows: {actual}"
        )

        print("[SUCCESS] Station repair completed")

    finally:

        for df in reversed(cached):
            df.unpersist()

        spark.stop()


if __name__ == "__main__":
    main()