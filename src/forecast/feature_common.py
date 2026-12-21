from pyspark.sql import functions as F
from pyspark.sql.window import Window
from forecast.columns import FEATURE_COLUMNS

from common.time_axis import hour_bounds


def hour_grid(spark, start, end):
    if spark.conf.get("spark.sql.session.timeZone") != "America/New_York":
        raise ValueError("Expected America/New_York Spark session time zone")
    a, b = hour_bounds(start, end)
    return spark.range(a, b, 3600).selectExpr("timestamp_seconds(id) AS event_hour")


def validate_platform_hours(spark, source, start, end):
    expected = hour_grid(spark, start, end)
    actual = source.select("event_hour").distinct()
    missing = expected.join(actual, "event_hour", "left_anti").limit(5).collect()
    extra = actual.join(expected, "event_hour", "left_anti").limit(5).collect()
    if missing or extra:
        raise ValueError(f"Platform hour coverage mismatch: missing={missing}, extra={extra}; check input coverage and DST ambiguity before zero filling")


def build_grid(spark, source, scope, start, end):
    hours = hour_grid(spark, start, end)

    grid = scope.select("station_id").crossJoin(hours)

    observed = source.select(
        "station_id", "event_hour", "departures", "arrivals",
        "repaired_departures", "repaired_arrivals",
        "anomaly_departures", "anomaly_arrivals"
    ).withColumn("is_observed", F.lit(1))

    result = grid.join(
        observed,
        ["station_id", "event_hour"],
        "left"
    )

    return result.fillna(0, subset=[
        "departures", "arrivals",
        "repaired_departures", "repaired_arrivals",
        "anomaly_departures", "anomaly_arrivals",
        "is_observed"
    ])


def build_features(grid, train_end, valid_end):
    w = Window.partitionBy("station_id").orderBy("event_hour")

    w3 = w.rowsBetween(-3, -1)
    w24 = w.rowsBetween(-24, -1)
    w168 = w.rowsBetween(-168, -1)

    result = (
        grid
        .withColumn("event_date", F.to_date("event_hour"))
        .withColumn("hour_of_day", F.hour("event_hour"))
        .withColumn("day_of_week", F.dayofweek("event_hour"))
        .withColumn(
            "is_weekend",
            F.col("day_of_week").isin(1, 7).cast("int")
        )
        .withColumn(
            "hour_sin",
            F.sin(F.col("hour_of_day") * 2 * 3.141592653589793 / 24)
        )
        .withColumn(
            "hour_cos",
            F.cos(F.col("hour_of_day") * 2 * 3.141592653589793 / 24)
        )
        .withColumn(
            "departures_lag_1h", F.lag("departures", 1).over(w)
        )
        .withColumn(
            "departures_lag_24h", F.lag("departures", 24).over(w)
        )
        .withColumn(
            "departures_lag_168h", F.lag("departures", 168).over(w)
        )
        .withColumn(
            "arrivals_lag_1h", F.lag("arrivals", 1).over(w)
        )
        .withColumn(
            "arrivals_lag_24h", F.lag("arrivals", 24).over(w)
        )
        .withColumn(
            "departures_avg_3h", F.avg("departures").over(w3)
        )
        .withColumn(
            "departures_avg_24h", F.avg("departures").over(w24)
        )
        .withColumn(
            "departures_avg_168h", F.avg("departures").over(w168)
        )
        .withColumn(
            "departures_std_24h", F.stddev_pop("departures").over(w24)
        )
        .withColumn(
            "observed_rate_24h", F.avg("is_observed").over(w24)
        )
        .withColumn(
            "repair_count_24h",
            F.sum(
                F.col("repaired_departures")
                + F.col("repaired_arrivals")
            ).over(w24)
        )
        .withColumn(
            "anomaly_count_24h",
            F.sum(
                F.col("anomaly_departures")
                + F.col("anomaly_arrivals")
            ).over(w24)
        )
    )

    return (
        result.dropna(subset=FEATURE_COLUMNS)
        .withColumn("label", F.col("departures").cast("double"))
        .withColumn(
            "dataset",
            F.when(
                F.col("event_date") <= train_end, "train"
            ).when(
                F.col("event_date") <= valid_end, "validation"
            ).otherwise("test")
        )
    )
