
# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

import argparse
from datetime import date
from pathlib import Path

from pyspark.sql import functions as F

from common.spark_common import create_spark
from common.quality_checks import validate_metrics


SQL_DIR = Path(__file__).resolve().parents[2] / "sql" / "ads"

MODULES = {
    "od": ("ads_station_od", [
        "origin_station_id", "destination_station_id", "day_type"
    ]),
    "profile": ("ads_station_profile", ["station_id"]),
    "pressure": ("ads_station_pressure_daily", [
        "station_id", "event_date"
    ]),
    "quality": ("ads_station_quality_impact", ["station_id"])
}


def read_dates(spark, table, start, end):
    return spark.table(table).where(
        F.col("event_date").between(start, end)
    )


def prepare_inputs(spark, module, start, end):
    hourly = read_dates(
        spark, "bike_dw.dws_station_flow_1h", start, end
    )
    hourly.createOrReplaceTempView("hourly_input")

    if module in ("profile", "pressure"):
        daily = read_dates(
            spark, "bike_dw.ads_station_demand_daily", start, end
        )
        daily.createOrReplaceTempView("daily_input")

    if module == "profile":
        month = start.strftime("%Y%m")

        if month != end.strftime("%Y%m"):
            raise ValueError("Profile currently requires one calendar month")

        station = spark.table("bike_dw.dim_station_monthly").where(
            F.col("source_month") == month
        ).select(
            "station_id",
            "representative_name",
            F.col("latitude").alias("median_lat"),
            F.col("longitude").alias("median_lng")
        )

        if station.count() != station.select("station_id").distinct().count():
            raise ValueError("Duplicate station dimension keys")

        station.createOrReplaceTempView("station_input")

    if module == "od":
        trip = spark.table("bike_dw.dwd_trip_detail").where(
            F.to_date("started_at").between(start, end)
        )

        event = spark.table("bike_dw.dwd_station_event").join(
            trip.select("source_month", "ride_id"),
            ["source_month", "ride_id"],
            "left_semi"
        )

        trip.createOrReplaceTempView("trip_input")
        event.createOrReplaceTempView("od_event_input")

    return hourly


def validate_od(spark, df):
    paired = spark.sql("""
        SELECT source_month, ride_id
        FROM od_event_input
        GROUP BY source_month, ride_id
        HAVING COUNT_IF(event_type = 'DEPARTURE') = 1
            AND COUNT_IF(event_type = 'ARRIVAL') = 1
            AND COUNT(*) = 2
    """)

    total_orders = spark.table("trip_input").count()
    paired_orders = paired.count()

    if total_orders == 0 or paired_orders == 0:
        raise ValueError("Empty OD analysis input")

    print(f"[DQ] Total orders: {total_orders}")
    print(f"[DQ] Paired orders: {paired_orders}")
    print(f"[DQ] Excluded orders: {total_orders - paired_orders}")
    print(f"[DQ] OD coverage: {paired_orders / total_orders:.6f}")

    return validate_metrics(
        df=df,
        expressions=[
            "COUNT(*) AS rows",
            """COUNT(DISTINCT origin_station_id,
                destination_station_id, day_type) AS unique_keys""",
            "SUM(trip_count) AS paired_orders",
            "SUM(repaired_trips) AS repaired_trips",
            "SUM(anomaly_trips) AS anomaly_trips",
            """COUNT_IF(
                origin_station_id IS NULL
                OR destination_station_id IS NULL
                OR day_type IS NULL
                OR trip_count <= 0
                OR observed_days <= 0
                OR repaired_trips NOT BETWEEN 0 AND trip_count
                OR anomaly_trips NOT BETWEEN 0 AND trip_count
                OR member_trips + casual_trips > trip_count
            ) AS invalid_rows"""
        ],
        expected={
            "paired_orders": paired_orders,
            "invalid_rows": 0
        },
        stage="ADS OD routes"
    )


def validate_flow_module(df, source, module):
    expected = source.selectExpr(
        "SUM(departures) AS departures",
        "SUM(arrivals) AS arrivals",
        "SUM(repaired_departures) AS repaired_departures",
        "SUM(repaired_arrivals) AS repaired_arrivals",
        "SUM(anomaly_departures) AS anomaly_departures",
        "SUM(anomaly_arrivals) AS anomaly_arrivals",
        "COUNT(DISTINCT station_id) AS stations",
        "COUNT(DISTINCT station_id, event_date) AS station_days"
    ).first().asDict()

    if expected["stations"] == 0:
        raise ValueError("Empty flow analysis input")

    if module == "profile":
        expressions = [
            "COUNT(*) AS rows",
            "COUNT(DISTINCT station_id) AS unique_keys",
            "SUM(total_departures) AS departures",
            "SUM(total_arrivals) AS arrivals",
            "SUM(repaired_departures) AS repaired_departures",
            "SUM(repaired_arrivals) AS repaired_arrivals",
            "SUM(observed_days) AS station_days",
            """COUNT_IF(
                station_id IS NULL
                OR observed_days <= 0
                OR total_flow <> total_departures + total_arrivals
                OR total_net_outflow <> total_departures - total_arrivals
                OR imbalance_ratio NOT BETWEEN 0 AND 1
            ) AS invalid_rows"""
        ]

        checks = {
            k: expected[k] for k in [
                "departures", "arrivals",
                "repaired_departures", "repaired_arrivals",
                "station_days"
            ]
        }
        checks["rows"] = expected["stations"]

    elif module == "pressure":
        expressions = [
            "COUNT(*) AS rows",
            "COUNT(DISTINCT station_id, event_date) AS unique_keys",
            "SUM(departures) AS departures",
            "SUM(arrivals) AS arrivals",
            """COUNT_IF(
                station_id IS NULL
                OR event_date IS NULL
                OR net_outflow <> departures - arrivals
                OR max_cumulative_outflow < 0
                OR max_cumulative_inflow < 0
                OR max_cumulative_outflow > departures
                OR max_cumulative_inflow > arrivals
                OR flow_swing <>
                    max_cumulative_outflow + max_cumulative_inflow
                OR replenishment_score NOT BETWEEN 0 AND 1
                OR removal_score NOT BETWEEN 0 AND 1
            ) AS invalid_rows"""
        ]

        checks = {
            "departures": expected["departures"],
            "arrivals": expected["arrivals"],
            "rows": expected["station_days"]
        }

    else:
        expressions = [
            "COUNT(*) AS rows",
            "COUNT(DISTINCT station_id) AS unique_keys",
            "SUM(governed_departures) AS departures",
            "SUM(governed_arrivals) AS arrivals",
            "SUM(repaired_departures) AS repaired_departures",
            "SUM(repaired_arrivals) AS repaired_arrivals",
            "SUM(anomaly_departures) AS anomaly_departures",
            "SUM(anomaly_arrivals) AS anomaly_arrivals",
            "SUM(repair_flow_impact) AS repair_impact",
            "SUM(anomaly_flow_impact) AS anomaly_impact",
            """COUNT_IF(
                station_id IS NULL
                OR original_departures < 0
                OR original_arrivals < 0
                OR normal_departures < 0
                OR normal_arrivals < 0
                OR repair_flow_impact <>
                    repaired_departures + repaired_arrivals
                OR anomaly_flow_impact <>
                    anomaly_departures + anomaly_arrivals
            ) AS invalid_rows"""
        ]

        checks = {
            k: expected[k] for k in [
                "departures", "arrivals",
                "repaired_departures", "repaired_arrivals",
                "anomaly_departures", "anomaly_arrivals"
            ]
        }

        checks.update({
            "rows": expected["stations"],
            "repair_impact": (
                expected["repaired_departures"]
                + expected["repaired_arrivals"]
            ),
            "anomaly_impact": (
                expected["anomaly_departures"]
                + expected["anomaly_arrivals"]
            )
        })

    return validate_metrics(
        df=df,
        expressions=expressions,
        expected={**checks, "invalid_rows": 0},
        stage=f"ADS {module}"
    )


def show_results(df, module):
    print(f"[SAMPLE] {module}")

    if module == "od":
        df.orderBy(F.desc("trip_count")).select(
            "origin_station_id", "destination_station_id",
            "day_type", "trip_count", "avg_normal_duration_min",
            "repaired_trips"
        ).show(15, truncate=False)

    elif module == "profile":
        df.orderBy(F.desc("total_flow")).select(
            "station_id", "representative_name",
            "total_departures", "total_arrivals",
            "flow_level", "balance_type",
            "peak_flow_pattern", "day_type_preference"
        ).show(15, truncate=False)

        df.groupBy("flow_level", "balance_type").count().show()

    elif module == "pressure":
        df.groupBy("dispatch_candidate").count().show()

        df.orderBy(
            F.desc("max_cumulative_outflow")
        ).select(
            "station_id", "event_date", "departures", "arrivals",
            "max_cumulative_outflow", "max_cumulative_inflow",
            "replenishment_score", "dispatch_candidate"
        ).show(15, truncate=False)

    else:
        df.orderBy(F.desc("repair_flow_impact")).select(
            "station_id", "governed_flow", "repair_flow_impact",
            "repair_impact_ratio", "repair_rank_change",
            "repair_direction_changed"
        ).show(15, truncate=False)

        df.selectExpr(
            "SUM(repair_flow_impact) AS total_repair_impact",
            "SUM(anomaly_flow_impact) AS total_anomaly_impact",
            "COUNT_IF(repair_flow_impact > 0) AS repaired_stations",
            """COUNT_IF(repair_direction_changed)
                AS direction_changed_stations""",
            "COUNT_IF(repair_rank_change <> 0) AS rank_changed_stations"
        ).show(truncate=False)


def publish(spark, df, table, keys, expected_rows):
    df.write.format("parquet").mode("errorifexists").saveAsTable(table)

    saved = spark.table(table).select(*df.columns)

    if saved.count() != expected_rows:
        raise ValueError(f"Published row count mismatch: {table}")

    if saved.select(*keys).distinct().count() != expected_rows:
        raise ValueError(f"Published key mismatch: {table}")

    if (
        saved.exceptAll(df).limit(1).count()
        or df.exceptAll(saved).limit(1).count()
    ):
        raise ValueError(f"Published content mismatch: {table}")

    print(f"[CHECK] Published rows: {expected_rows}")
    print(f"[SUCCESS] Published {table}")


def run_module(spark, module, start, end):
    name, keys = MODULES[module]
    table = f"bike_dw.{name}"

    if spark.catalog.tableExists(table):
        raise FileExistsError(table)

    print(f"\n[MODULE] {module}")
    print("[STEP 1/4] Preparing inputs")

    source = prepare_inputs(spark, module, start, end)

    print("[STEP 2/4] Executing SQL")

    sql = (SQL_DIR / f"{name}.sql").read_text(encoding="utf-8")

    df = (
        spark.sql(sql)
        .withColumn("analysis_start", F.lit(start))
        .withColumn("analysis_end", F.lit(end))
        .persist()
    )

    try:
        print("[STEP 3/4] Validating results")

        if module == "od":
            summary = validate_od(spark, df)
        else:
            summary = validate_flow_module(df, source, module)

        if summary["rows"] == 0:
            raise ValueError("Empty ADS result")

        if summary["rows"] != summary["unique_keys"]:
            raise ValueError("Duplicate ADS keys")

        show_results(df, module)

        print("[STEP 4/4] Publishing result")

        publish(spark, df, table, keys, summary["rows"])

    finally:
        df.unpersist()


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--module", required=True,
        choices=[*MODULES, "all"]
    )
    parser.add_argument("--start", required=True, type=date.fromisoformat)
    parser.add_argument("--end", required=True, type=date.fromisoformat)

    args = parser.parse_args()

    if args.start > args.end:
        parser.error("Invalid analysis date range")

    modules = list(MODULES) if args.module == "all" else [args.module]

    spark = create_spark("citibike-ads-operations")

    try:
        for module in modules:
            table = f"bike_dw.{MODULES[module][0]}"

            if spark.catalog.tableExists(table):
                raise FileExistsError(table)

        for module in modules:
            run_module(spark, module, args.start, args.end)

        print("[SUCCESS] ADS operations completed")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()