from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor, GBTRegressor
from forecast.columns import FEATURE_COLUMNS

def build_estimators():
    return {
        "linear_regression": LinearRegression(
            maxIter=50,
            regParam=0.1
        ),
        "random_forest": RandomForestRegressor(
            numTrees=40,
            maxDepth=6,
            seed=42
        ),
        "gbt": GBTRegressor(
            maxIter=25,
            maxDepth=4,
            stepSize=0.1,
            seed=42
        )
    }


def build_pipeline(estimator):
    assembler = VectorAssembler(
        inputCols=FEATURE_COLUMNS,
        outputCol="features",
        handleInvalid="error"
    )

    return Pipeline(stages=[assembler, estimator])


def evaluate(predictions, name, dataset):
    result = predictions.selectExpr(
        "COUNT(*) AS samples",
        "AVG(ABS(label - prediction)) AS mae",
        "SQRT(AVG(POW(label - prediction, 2))) AS rmse",

        """SUM(ABS(label - prediction))
            / NULLIF(SUM(ABS(label)), 0) AS wape""",

        "AVG(prediction - label) AS bias",
        "SUM(label) AS actual_total",
        "SUM(prediction) AS predicted_total"
    ).first().asDict()

    result["model_name"] = name
    result["dataset"] = dataset

    print(f"[METRICS] {name} / {dataset}: {result}")

    return result


def check_prediction(df, expected_rows):
    metrics = df.selectExpr(
        "COUNT(*) AS rows",
        "COUNT(DISTINCT station_id, event_hour) AS keys",

        """COUNT_IF(
            prediction IS NULL
            OR ISNAN(prediction)
            OR ABS(prediction) = CAST('Infinity' AS DOUBLE)
            OR prediction < 0
        ) AS invalid_predictions"""
    ).first()

    if (
        metrics.rows != expected_rows
        or metrics.keys != expected_rows
        or metrics.invalid_predictions != 0
    ):
        raise ValueError(f"Invalid predictions: {metrics}")
