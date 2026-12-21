
# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

import argparse
from datetime import date, timedelta
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common.spark_common import create_spark
from common.time_axis import elapsed_hours, feature_splits
from forecast.feature_common import validate_platform_hours


from forecast.feature_common import build_grid as _build_grid, build_features as _build_features

SOURCE = "bike_dw.dws_station_flow_1h"
SCOPE = "bike_dw.ads_forecast_station_scope"
TARGET = "bike_dw.ads_station_forecast_features"

START = "2025-01-02"
END = "2025-01-30"

TRAIN_END = "2025-01-20"
VALID_END = "2025-01-25"

TOP_N = 100
MIN_OBSERVED_DAYS = 18

from forecast.columns import FEATURE_COLUMNS


def build_scope(source):
    history = source.where(
        F.col("event_date") <= TRAIN_END
    )

    return (
        history.groupBy("station_id")
        .agg(
            F.sum("departures").alias("history_departures"),
            F.countDistinct("event_date").alias("observed_days"),
            F.count("*").alias("observed_hours")
        )
        .where(F.col("observed_days") >= MIN_OBSERVED_DAYS)
        .orderBy(F.desc("history_departures"), "station_id")
        .limit(TOP_N)
    )


def build_grid(spark, source, scope):
    return _build_grid(spark, source, scope, START, END)


def build_features(grid):
    return _build_features(grid, TRAIN_END, VALID_END)


def main():
    global START, END, TRAIN_END, VALID_END, SCOPE, TARGET, MIN_OBSERVED_DAYS
    from forecast.inc_model_config import batch_id, snapshot
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch", required=True, type=batch_id)
    for field in ("start", "end", "train-end", "valid-end"):
        parser.add_argument("--" + field, required=True, type=date.fromisoformat)
    args = parser.parse_args()
    if not args.start + timedelta(days=7) <= args.train_end < args.valid_end < args.end:
        parser.error("Need 7 warm-up days, training, validation and test periods")
    import math
    MIN_OBSERVED_DAYS = math.ceil(((args.train_end - args.start).days + 1) * 0.9)
    START, END, TRAIN_END, VALID_END = map(str, (args.start, args.end, args.train_end, args.valid_end))
    SCOPE = snapshot(SCOPE, args.batch)
    TARGET = snapshot(TARGET, args.batch)
    total_hours = elapsed_hours(args.start, args.end)
    expected_splits = feature_splits(args.start, args.end, args.train_end, args.valid_end, TOP_N)
    spark = create_spark("citibike-forecast-features")
    cached = []

    try:
        for table in [SCOPE, TARGET]:
            if spark.catalog.tableExists(table):
                raise FileExistsError(table)

        print("[STEP 1/5] Reading historical demand")

        source = spark.table(SOURCE).where(
            F.col("event_date").between(START, END)
        )

        source_metrics = source.selectExpr(
            "COUNT(*) AS rows",
            "COUNT(DISTINCT station_id, event_hour) AS keys"
        ).first()

        if source_metrics.rows != source_metrics.keys:
            raise ValueError("Duplicate source station hours")

        validate_platform_hours(spark, source, START, END)

        print("[STEP 2/5] Selecting forecast stations")

        scope = build_scope(source).persist()
        cached.append(scope)

        station_count = scope.count()

        if station_count != TOP_N:
            raise ValueError(
                f"Expected {TOP_N} stations, got {station_count}"
            )

        scope.show(10, truncate=False)

        print("[STEP 3/5] Building continuous hour grid")

        grid = build_grid(spark, source, scope).persist()
        cached.append(grid)

        expected_grid_rows = station_count * total_hours

        if grid.count() != expected_grid_rows:
            raise ValueError("Unexpected hour grid size")

        selected_source = source.join(
            scope.select("station_id"),
            ["station_id"], "left_semi"
        )

        source_totals = selected_source.selectExpr(
            "SUM(departures)", "SUM(arrivals)"
        ).first()

        grid_totals = grid.selectExpr(
            "SUM(departures)", "SUM(arrivals)"
        ).first()

        if source_totals != grid_totals:
            raise ValueError("Grid flow reconciliation failed")

        print(f"[CHECK] Grid rows: {expected_grid_rows}")

        print("[STEP 4/5] Generating forecast features")

        features = build_features(grid).persist()
        cached.append(features)

        summary = features.selectExpr(
            "COUNT(*) AS rows",
            "COUNT(DISTINCT station_id, event_hour) AS keys",
            "COUNT_IF(label < 0) AS invalid_labels",
            "MIN(event_hour) AS first_hour",
            "MAX(event_hour) AS last_hour"
        ).first().asDict()

        expected_rows = station_count * (total_hours - 168)

        if (
            summary["rows"] != expected_rows
            or summary["keys"] != expected_rows
            or summary["invalid_labels"] != 0
        ):
            raise ValueError(f"Invalid features: {summary}")

        print("[CHECK] Feature summary:", summary)

        splits = {
            row["dataset"]: row["count"]
            for row in features.groupBy("dataset").count().collect()
        }


        if splits != expected_splits:
            raise ValueError(f"Invalid dataset split: {splits}")

        print("[CHECK] Dataset splits:", splits)

        features.groupBy("dataset").agg(
            F.avg("label").alias("avg_departures"),
            F.avg("is_observed").alias("observed_hour_rate")
        ).show(truncate=False)

        print("[STEP 5/5] Publishing features")

        scope.withColumn("analysis_start", F.lit(START)).withColumn("analysis_end", F.lit(END)).withColumn("train_end", F.lit(TRAIN_END)).withColumn("validation_end", F.lit(VALID_END)).write.format("parquet").mode(
            "errorifexists"
        ).saveAsTable(SCOPE)

        features.repartition(4, "event_date").write \
            .format("parquet") \
            .mode("errorifexists") \
            .partitionBy("event_date") \
            .saveAsTable(TARGET)

        if spark.table(SCOPE).count() != station_count:
            raise ValueError("Published station scope mismatch")

        if spark.table(TARGET).count() != expected_rows:
            raise ValueError("Published feature count mismatch")

        print("[SUCCESS] Forecast features completed")

    finally:
        for df in cached:
            df.unpersist()

        spark.stop()


if __name__ == "__main__":
    main()