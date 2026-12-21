
# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

import argparse
import re

from pyspark.sql import functions as F

from common.spark_common import create_spark
from common.cache import keep_cached
from dwd.build_dim_station import write_partition


AUDIT_TABLE = "bike_dw.dq_trip_audit_monthly"

POLICY_VERSION = "v1.0"


def main():

    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)
    args = parser.parse_args()

    month = args.month

    if not re.fullmatch(r"\d{4}(0[1-9]|1[0-2])", month):
        parser.error("Invalid month")

    spark = create_spark("citibike-dq-trip-audit")

    cached = []

    def keep(df):
        return keep_cached(df, cached)

    try:

        print("[STEP 1/5] Reading governance inputs")

        trip = (
            spark.table("bike_dw.dwd_trip_detail")
            .where(F.col("source_month") == month)
        )

        repair = keep(
            spark.table("bike_dw.dq_station_repair")
            .where(F.col("source_month") == month)
        )

        station = (
            spark.table("bike_dw.dim_station_monthly")
            .where(F.col("source_month") == month)
            .select("station_id")
            .distinct()
        )

        trip_metrics = trip.selectExpr(
            "COUNT(*) AS total_orders",

            "COUNT_IF(start_station_missing) AS missing_start",

            "COUNT_IF(end_station_missing) AS missing_end",

            "COUNT_IF(duration_anomaly_flag) AS anomaly_duration",

            """COUNT_IF(
                start_station_missing
                OR end_station_missing
                OR duration_anomaly_flag
            ) AS anomaly_orders"""
        ).first().asDict()

        if trip_metrics["total_orders"] == 0:
            raise ValueError("Empty DWD partition")

        expected_missing = (
            trip_metrics["missing_start"]
            + trip_metrics["missing_end"]
        )

        print("[DQ] Original trip metrics:", trip_metrics)

        print("[STEP 2/5] Validating repair decisions")

        repair_metrics = repair.selectExpr(
            "COUNT(*) AS total_events",

            """COUNT(DISTINCT ride_id, event_type)
               AS unique_events""",

            """COUNT_IF(repaired_station_id IS NOT NULL)
               AS repaired_events"""
        ).first().asDict()

        if (
            repair_metrics["total_events"] != expected_missing
            or repair_metrics["unique_events"] != expected_missing
        ):
            raise ValueError("Invalid repair decision counts")

        approved = keep(
            repair.where(
                F.col("repair_status") == "repaired_by_name"
            ).select(
                "source_month",
                "ride_id",
                "event_type",
                "repaired_station_id"
            )
        )

        approved_count = approved.count()

        if approved_count != repair_metrics["repaired_events"]:
            raise ValueError("Repair status mismatch")

        if approved.where(
            F.col("repaired_station_id").isNull()
            | (F.trim("repaired_station_id") == "")
        ).count() != 0:

            raise ValueError("Empty repaired station ID")

        unknown_ids = (
            approved.join(
                F.broadcast(station),
                approved.repaired_station_id
                == station.station_id,
                "left_anti"
            ).count()
        )

        if unknown_ids != 0:
            raise ValueError("Unknown repaired station IDs")

        # 3. 将订单转换为统一端点粒度
        print("[STEP 3/5] Reconciling station endpoints")

        def endpoint(prefix, event_type):

            return trip.select(
                "source_month",
                "ride_id",

                F.lit(event_type).alias("event_type"),

                F.col(f"{prefix}_station_id")
                 .alias("original_station_id"),

                F.col(f"{prefix}_station_missing")
                 .alias("original_missing"),

                "duration_anomaly_flag"
            )

        events = endpoint(
            "start", "departure"
        ).unionByName(
            endpoint("end", "arrival")
        )

        keys = [
            "source_month",
            "ride_id",
            "event_type"
        ]

        original_missing_keys = keep(
            events
            .where(F.col("original_missing"))
            .select(*keys)
        )

        decision_keys = repair.select(*keys)

        missing_decisions = (
            original_missing_keys.join(
                F.broadcast(decision_keys),
                keys,
                "left_anti"
            ).count()
        )

        extra_decisions = (
            decision_keys.join(
                original_missing_keys,
                keys,
                "left_anti"
            ).count()
        )

        if missing_decisions or extra_decisions:
            raise ValueError(
                "Repair decision keys do not match "
                "original missing events"
            )

        governed = (
            events.join(
                F.broadcast(approved),
                keys,
                "left"
            )
            .withColumn(
                "effective_station_id",

                F.when(
                    F.col("original_missing"),
                    F.col("repaired_station_id")
                )
                .otherwise(
                    F.col("original_station_id")
                )
            )
        )

        # 4. 治理前后指标对账
        print("[STEP 4/5] Comparing before and after")

        comparison = governed.groupBy(
            "event_type"
        ).agg(

            F.count("*")
             .alias("total_events"),

            F.count_if("original_missing")
             .alias("missing_before"),

            F.count_if(
                F.col("repaired_station_id").isNotNull()
            ).alias("repaired_events"),

            F.count_if(
                F.col("effective_station_id").isNull()
                | (F.trim("effective_station_id") == "")
            ).alias("missing_after"),

            F.count_if(
                F.col("effective_station_id").isNotNull()
                & (F.trim("effective_station_id") != "")
            ).alias("valid_after"),

            F.count_if(
                F.col("duration_anomaly_flag")
                & F.col("repaired_station_id").isNotNull()
            ).alias("repaired_duration_anomaly"),

            F.count_if(
                F.col("duration_anomaly_flag")
                & F.col("effective_station_id").isNotNull()
                & (F.trim("effective_station_id") != "")
            ).alias("valid_duration_anomaly")
        )

        comparison = keep(comparison)

        comparison.orderBy("event_type").show(
            truncate=False
        )

        rows = {
            r["event_type"]: r.asDict()
            for r in comparison.collect()
        }

        if set(rows) != {"departure", "arrival"}:
            raise ValueError("Missing event type")

        for event_type, r in rows.items():

            if r["total_events"] != trip_metrics["total_orders"]:
                raise ValueError("Endpoint count mismatch")

            if (
                r["missing_before"] - r["repaired_events"]
                != r["missing_after"]
            ):
                raise ValueError("Missing count mismatch")

            if (
                r["valid_after"] + r["missing_after"]
                != r["total_events"]
            ):
                raise ValueError("Endpoint balance mismatch")

        if sum(
            r["repaired_events"]
            for r in rows.values()
        ) != approved_count:

            raise ValueError("Applied repair count mismatch")

        # 5. 写入月度质量审计表
        print("[STEP 5/5] Writing monthly audit")

        audit = (
            comparison
            .withColumn(
                "policy_version",
                F.lit(POLICY_VERSION)
            )
            .withColumn(
                "processed_at",
                F.current_timestamp()
            )
            .withColumn(
                "source_month",
                F.lit(month)
            )
        )

        write_partition(
            spark,
            audit,
            AUDIT_TABLE,
            month
        )

        actual = (
            spark.table(AUDIT_TABLE)
            .where(F.col("source_month") == month)
            .count()
        )

        if actual != 2:
            raise ValueError("Audit row count mismatch")

        print("[CHECK] Audit rows:", actual)

        print(
            "[SUCCESS] Trip governance audit completed"
        )

    finally:

        for df in reversed(cached):
            df.unpersist()

        spark.stop()


if __name__ == "__main__":
    main()