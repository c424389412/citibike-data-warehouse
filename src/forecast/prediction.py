import argparse
from datetime import datetime
from pyspark.ml import PipelineModel
from pyspark.sql import functions as F
from common.spark_common import create_spark
from common.time_axis import target_epoch
from forecast.columns import FEATURE_COLUMNS
from forecast.inc_model_config import batch_id
from forecast.training import (METRICS_TABLE, BASELINES, check_prediction,
    table_for, root_for, prediction_column)

FEATURE_TABLE = "bike_dw.ads_station_forecast_features"
TARGET_TABLE = "bike_dw.ads_station_forecast_result"

MODELS = [
    *BASELINES,
    "linear_regression",
    "random_forest",
    "gbt"
]


def main(incremental=False):
    parser = argparse.ArgumentParser()
    if incremental:
        parser.add_argument("--batch", required=True, type=batch_id)

    parser.add_argument(
        "--target-hour",
        required=True,
        type=lambda value: datetime.strptime(
            value, "%Y-%m-%d %H:%M:%S"
        )
    )

    parser.add_argument(
        "--model",
        choices=["best", *MODELS],
        default="best"
    )

    args = parser.parse_args()
    batch = args.batch if incremental else None
    model_root = root_for(batch)
    metrics_table = table_for(METRICS_TABLE, batch)
    feature_table = table_for(FEATURE_TABLE, batch)
    target_table = table_for(TARGET_TABLE, batch)

    if args.target_hour.minute or args.target_hour.second:
        parser.error("Target time must be aligned to an hour")

    target = args.target_hour.strftime("%Y-%m-%d %H:%M:%S")

    epoch = target_epoch(target)
    spark = create_spark("citibike-batch-prediction")

    try:
        print("[STEP 1/4] Selecting model")

        if spark.catalog.tableExists(target_table):
            raise FileExistsError(target_table)

        metrics = spark.table(metrics_table).where(
            F.col("dataset") == "validation"
        )

        name = args.model

        if name == "best":
            selected = metrics.where(
                F.col("is_selected")
            ).select("model_name").collect()

            if len(selected) != 1:
                raise ValueError("Invalid selected model")

            name = selected[0]["model_name"]

        print(f"[MODEL] {name}")
        print(f"[TARGET] {target}")

        print("[STEP 2/4] Reading historical feature snapshot")

        features = spark.table(feature_table).where(
            F.col("event_hour").cast("long") == F.lit(epoch)
        ).where(
            F.col("dataset") == "test"
        ).select(
            "station_id", "event_hour",
            *FEATURE_COLUMNS
        )

        expected_rows = spark.table(
            table_for("bike_dw.ads_forecast_station_scope", batch)
        ).count()

        if features.count() != expected_rows:
            raise ValueError(
                "Target hour is outside test range "
                "or feature snapshot is incomplete"
            )

        print("[STEP 3/4] Running batch predictions")

        if name in BASELINES:
            result = features.withColumn(
                "prediction",
                F.col(BASELINES[name]).cast("double")
            )
        else:
            model = PipelineModel.load(
                f"{model_root}/{name}"
            )

            result = model.transform(features)

        result = result.select(
            "station_id",
            "event_hour",

            prediction_column(bool(batch)).alias("prediction"),

            "departures_lag_1h",
            "departures_lag_24h",
            "departures_lag_168h",

            F.lit(name).alias("model_name"),
            F.lit(batch or "v1").alias("model_version"),
            F.lit("historical_replay").alias("prediction_mode"),
            F.current_timestamp().alias("generated_at")
        )

        check_prediction(result, expected_rows)

        print("[STEP 4/4] Publishing predictions")

        result.write.format("parquet").mode(
            "errorifexists"
        ).saveAsTable(target_table)

        saved = spark.table(target_table)

        check_prediction(saved, expected_rows)

        saved.orderBy(
            F.desc("prediction")
        ).show(20, truncate=False)

        print(f"[CHECK] Predicted stations: {expected_rows}")
        print("[SUCCESS] Batch prediction completed")

    finally:
        spark.stop()

