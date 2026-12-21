import re
from pyspark.ml import PipelineModel
from pyspark.sql import functions as F
from common.spark_common import create_spark
from forecast.inc_model_config import batch_id, snapshot, model_path
from forecast.model_common import build_estimators, build_pipeline, evaluate, check_prediction
from forecast.columns import FEATURE_COLUMNS

SOURCE = "bike_dw.ads_station_forecast_features"
METRICS_TABLE = "bike_dw.ads_forecast_model_metrics"
EVALUATION_TABLE = "bike_dw.ads_forecast_evaluation"
MODEL_ROOT = "hdfs://hadoop01:9000/bike-dw/models/station_forecast/v1"
BASELINES = {"lag_1h": "departures_lag_1h", "lag_24h": "departures_lag_24h"}

def table_for(table, batch):
    return snapshot(table, batch) if batch else table

def root_for(batch):
    return model_path(batch) if batch else MODEL_ROOT

def prediction_column(strict):
    p = F.col("prediction")
    clipped = F.greatest(p, F.lit(0.0))
    if strict:
        return F.when(p.isNull() | F.isnan(p) | (F.abs(p) == float("inf")), p).otherwise(clipped)
    return clipped

def predict_rows(df, name, model=None, *, strict=True):
    if name in BASELINES:
        result = df.withColumn(
            "prediction",
            F.col(BASELINES[name]).cast("double")
        )
    else:
        result = model.transform(df)

    return result.select(
        "station_id",
        "event_hour",
        "event_date",
        "dataset",
        "is_observed",
        "label",

        prediction_column(strict).alias("prediction"),

        F.lit(name).alias("model_name")
    )

def train(batch=None, *, regression_tag=None, spark_factory=create_spark):
    source = table_for(SOURCE, batch)
    metrics_table = table_for(METRICS_TABLE, batch)
    evaluation_table = table_for(EVALUATION_TABLE, batch)
    model_root = root_for(batch)
    version = batch or "v1"
    def predict(df, name, model=None):
        return predict_rows(df, name, model, strict=bool(batch))
    if regression_tag is not None:
        if not re.fullmatch(r"[a-z0-9_]{1,48}", regression_tag):
            raise ValueError("Invalid regression tag")
        if batch not in (None, "b202502"):
            raise ValueError("Regression mode supports the two existing versions only")
        database = "bike_dw_regression_" + regression_tag
        metrics_table = f"{database}.metrics_{version}"
        evaluation_table = f"{database}.evaluation_{version}"
        model_root = f"hdfs://hadoop01:9000/bike-dw/regression/{regression_tag}/models/{version}"
    spark = spark_factory("citibike-forecast-training")
    cached = []

    try:
        if regression_tag is not None:
            spark.sql(f"CREATE DATABASE IF NOT EXISTS {database} LOCATION 'hdfs://hadoop01:9000/bike-dw/regression/{regression_tag}/tables'")
            location = dict((row[0], row[1]) for row in spark.sql(f"DESCRIBE DATABASE EXTENDED {database}").collect()).get("Location", "")
            if location.rstrip("/") != f"hdfs://hadoop01:9000/bike-dw/regression/{regression_tag}/tables":
                raise RuntimeError("Regression database location mismatch")
        for table in [metrics_table, evaluation_table]:
            if spark.catalog.tableExists(table):
                raise FileExistsError(table)

        jvm = spark.sparkContext._jvm
        conf = spark.sparkContext._jsc.hadoopConfiguration()
        path = jvm.org.apache.hadoop.fs.Path(model_root)
        fs = path.getFileSystem(conf)

        if fs.exists(path):
            raise FileExistsError(model_root)

        print("[STEP 1/6] Loading feature datasets")

        source = spark.table(source)

        datasets = {}

        for name in ["train", "validation", "test"]:
            df = source.where(
                F.col("dataset") == name
            ).persist()

            cached.append(df)
            datasets[name] = df

            if df.count() == 0:
                raise ValueError(f"Empty dataset: {name}")

        train = datasets["train"]
        validation = datasets["validation"]
        test = datasets["test"]

        validation_rows = validation.count()
        test_rows = test.count()

        print("[STEP 2/6] Training candidate models")

        models = {}

        for name, estimator in build_estimators().items():
            print(f"[TRAIN] {name}")

            models[name] = build_pipeline(estimator).fit(train)

        print("[STEP 3/6] Evaluating validation dataset")

        names = [*BASELINES, *models]
        metrics = []

        for name in names:
            predictions = predict(
                validation, name, models.get(name)
            ).persist()

            try:
                check_prediction(predictions, validation_rows)

                metrics.append(
                    evaluate(predictions, name, "validation")
                )
            finally:
                predictions.unpersist()

        winner = min(
            metrics,
            key=lambda row: (row["mae"], row["model_name"])
        )["model_name"]

        best_ml = min(
            (row for row in metrics if row["model_name"] in models),
            key=lambda row: (row["mae"], row["model_name"])
        )["model_name"]

        print(f"[CHECK] Selected model: {winner}")
        print(f"[CHECK] Best ML model: {best_ml}")

        print("[STEP 4/6] Final test evaluation")

        test_results = None

        for name in names:
            predictions = predict(
                test, name, models.get(name)
            ).persist()

            try:
                check_prediction(predictions, test_rows)

                metrics.append(
                    evaluate(predictions, name, "test")
                )

                test_results = (
                    predictions if test_results is None
                    else test_results.unionByName(predictions)
                )

            finally:
                predictions.unpersist()

        test_results = test_results.withColumn(
            "is_selected",
            F.col("model_name") == winner
        ).persist()

        cached.append(test_results)

        expected_test_rows = test_rows * len(names)

        if test_results.count() != expected_test_rows:
            raise ValueError("Unexpected test result size")

        if test_results.select(
            "station_id", "event_hour", "model_name"
        ).distinct().count() != expected_test_rows:
            raise ValueError("Duplicate test prediction keys")

        print("[STEP 5/6] Saving and reloading ML models")

        for name, model in models.items():
            model_path = f"{model_root}/{name}"

            model.write().save(model_path)

            loaded = PipelineModel.load(model_path)

            original = predict(
                validation, name, model
            )

            restored = predict(
                validation, name, loaded
            )

            diff = original.alias("a").join(
                restored.alias("b"),
                ["station_id", "event_hour"]
            ).where(
                F.abs(
                    F.col("a.prediction") - F.col("b.prediction")
                ) > 1e-8
            ).limit(1).count()

            if diff:
                raise ValueError(f"Reload mismatch: {name}")

            print(f"[SUCCESS] Model saved: {model_path}")

        print("[STEP 6/6] Publishing evaluation results")

        metrics_df = spark.createDataFrame(metrics)

        metrics_df = (
            metrics_df
            .withColumn("is_selected", F.col("model_name") == winner)
            .withColumn("is_best_ml", F.col("model_name") == best_ml)
            .withColumn("model_version", F.lit(version))
        )

        metrics_df.write.format("parquet").mode(
            "errorifexists"
        ).saveAsTable(metrics_table)

        (test_results.withColumn("model_version", F.lit(version)) if batch else test_results).write.format("parquet").mode(
            "errorifexists"
        ).saveAsTable(evaluation_table)

        if spark.table(metrics_table).count() != 10:
            raise ValueError("Published metrics count mismatch")

        if spark.table(evaluation_table).count() != expected_test_rows:
            raise ValueError("Published evaluation count mismatch")

        metrics_df.select(
            "dataset", "model_name",
            "mae", "rmse", "wape",
            "bias", "is_selected"
        ).orderBy(
            "dataset", "mae"
        ).show(20, truncate=False)

        print("[SUCCESS] Forecast model training completed")

    finally:
        for df in cached:
            df.unpersist()

        spark.stop()
