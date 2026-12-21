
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

SQL_PATH = PROJECT_ROOT / "sql/dwd/dwd_station_event.sql"

STAGING_ROOT = (
    "hdfs://hadoop01:9000"
    "/bike-dw/warehouse/_staging"
)


def main():

    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)

    parser.add_argument(
        "--validate-only",
        action="store_true"
    )

    args = parser.parse_args()
    month = args.month

    if not re.fullmatch(
        r"\d{4}(0[1-9]|1[0-2])", month
    ):
        parser.error("Invalid month")

    staging_path = (
        f"{STAGING_ROOT}/"
        f"dwd_station_event_{month}"
    )

    spark = create_spark(
        "citibike-dwd-station-event"
    )

    try:

        # 1. 读取正式事实表及治理结果
        print("[STEP 1/6] Reading DWD and quality tables")

        trip = (
            spark.table("bike_dw.dwd_trip_detail")
            .where(F.col("source_month") == month)
        )

        repair = (
            spark.table("bike_dw.dq_station_repair")
            .where(F.col("source_month") == month)
            .select(
                "source_month",
                "ride_id",
                "event_type",
                "repair_status",
                "repaired_station_id",
                "rule_version"
            )
        )

        audit = (
            spark.table("bike_dw.dq_trip_audit_monthly")
            .where(F.col("source_month") == month)
        )

        # 2. 检查审计结果及JOIN键
        print("[STEP 2/6] Validating governance inputs")

        audit_records = audit.collect()

        audit_rows = {
            r["event_type"]: r.asDict()
            for r in audit_records
        }

        if (
            len(audit_records) != 2
            or set(audit_rows) != {"departure", "arrival"}
        ):
            raise ValueError("Invalid monthly audit")

        departure = audit_rows["departure"]
        arrival = audit_rows["arrival"]

        expected = {
            "departure_rows": departure["valid_after"],
            "arrival_rows": arrival["valid_after"],

            "total_rows": (
                departure["valid_after"]
                + arrival["valid_after"]
            ),

            "repaired_rows": (
                departure["repaired_events"]
                + arrival["repaired_events"]
            ),

            "duration_anomaly_rows": (
                departure["valid_duration_anomaly"]
                + arrival["valid_duration_anomaly"]
            )
        }

        print("[DQ] Expected event metrics:", expected)

        repair_metrics = repair.selectExpr(
            "COUNT(*) AS total_rows",

            """COUNT(DISTINCT ride_id, event_type)
               AS unique_keys""",

            """COUNT_IF(repaired_station_id IS NOT NULL)
               AS repaired_rows"""
        ).first().asDict()

        expected_repair_rows = (
            departure["missing_before"]
            + arrival["missing_before"]
        )

        if (
            repair_metrics["total_rows"]
            != expected_repair_rows

            or repair_metrics["unique_keys"]
            != expected_repair_rows

            or repair_metrics["repaired_rows"]
            != expected["repaired_rows"]
        ):
            raise ValueError("Repair audit mismatch")

        invalid_repair = repair.where(

            F.col("repair_status").isNull()

            | (
                F.col("repaired_station_id").isNotNull()
                & (
                    (F.trim("repaired_station_id") == "")
                    | (
                        F.col("repair_status")
                        != "repaired_by_name"
                    )
                )
            )

            | (
                (F.col("repair_status") == "repaired_by_name")
                & F.col("repaired_station_id").isNull()
            )
        ).count()

        if invalid_repair != 0:
            raise ValueError("Invalid repair decisions")

        # 3. 执行事件转换SQL
        print("[STEP 3/6] Generating governed events")

        trip.createOrReplaceTempView("dwd_trip")
        repair.createOrReplaceTempView("dq_repair")

        events = spark.sql(
            SQL_PATH.read_text(encoding="utf-8")
        )

        print("[PLAN] Station event generation")
        events.explain(mode="simple")

        # 4. 质量校验
        print("[STEP 4/6] Validating station events")

        check = validate_metrics(

            df=events,

            expressions=[

                "COUNT(*) AS total_rows",

                """COUNT_IF(event_type = 'DEPARTURE')
                   AS departure_rows""",

                """COUNT_IF(event_type = 'ARRIVAL')
                   AS arrival_rows""",

                """COUNT(DISTINCT ride_id, event_type)
                   AS unique_event_keys""",

                """COUNT_IF(
                    station_id_source = 'repaired_by_name'
                ) AS repaired_rows""",

                """COUNT_IF(duration_anomaly_flag)
                   AS duration_anomaly_rows""",

                """COUNT_IF(event_time IS NULL)
                   AS null_event_time""",

                """COUNT_IF(
                    station_id IS NULL
                    OR TRIM(station_id) = ''
                ) AS invalid_station_id""",

                """COUNT_IF(
                    NOT original_missing
                    AND NOT (station_id <=> original_station_id)
                ) AS changed_original_ids""",

                "MIN(event_date) AS min_event_date",

                "MAX(event_date) AS max_event_date"
            ],

            expected={
                **expected,

                "unique_event_keys": expected["total_rows"],

                "null_event_time": 0,

                "invalid_station_id": 0,

                "changed_original_ids": 0
            },

            stage=f"DWD station event {month}"
        )

        if args.validate_only:

            print(
                "[SUCCESS] Validation completed; "
                "staging write skipped"
            )

            return

        # 5. 写入HDFS Staging
        print("[STEP 5/6] Writing event staging")
        print(f"[PATH] {staging_path}")

        (
            events.write
            .mode("errorifexists")
            .option("compression", "snappy")
            .partitionBy("event_date")
            .parquet(staging_path)
        )

        # 6. 回读校验
        print("[STEP 6/6] Reading staging for validation")

        spark.conf.set(
            "spark.sql.sources.partitionColumnTypeInference.enabled",
            "true"
        )

        staging = spark.read.parquet(staging_path)

        actual_rows = staging.count()

        print(f"[CHECK] Staging rows: {actual_rows}")

        if actual_rows != check["total_rows"]:
            raise ValueError("Staging row count mismatch")

        if (
            staging.schema["event_date"]
            .dataType.simpleString() != "date"
        ):
            raise ValueError("event_date type mismatch")

        if (
            staging.schema["source_month"]
            .dataType.simpleString() != "string"
        ):
            raise ValueError("source_month type mismatch")

        print(
            "[SUCCESS] Station event staging "
            "validation passed"
        )

    finally:

        spark.stop()


if __name__ == "__main__":
    main()