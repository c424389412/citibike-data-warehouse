
# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

import argparse
import re
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common.spark_common import create_spark


PROJECT_ROOT = Path(__file__).resolve().parents[2]

SQL_PATH = PROJECT_ROOT / "sql/dwd/dim_station_monthly.sql"

MAP_TABLE = "bike_dw.dim_station_name_map"
DIM_TABLE = "bike_dw.dim_station_monthly"


def write_partition(spark, df, table, month):

    columns = [
        c for c in df.columns
        if c != "source_month"
    ]

    output = df.select(
        *columns,
        "source_month"
    )

    spark.conf.set(
        "spark.sql.sources.partitionOverwriteMode",
        "STATIC"
    )

    if not spark.catalog.tableExists(table):

        (
            output.write
            .format("parquet")
            .mode("errorifexists")
            .partitionBy("source_month")
            .saveAsTable(table)
        )

    else:

        # 检查已有表的字段与类型
        target_schema = [
            (f.name, f.dataType.simpleString())
            for f in spark.table(table).schema
        ]

        input_schema = [
            (f.name, f.dataType.simpleString())
            for f in output.schema
        ]

        if target_schema != input_schema:
            raise ValueError(
                f"Schema mismatch: {table}"
            )

        output.createOrReplaceTempView(
            "dim_write_input"
        )

        select_columns = ", ".join(
            f"`{c}`" for c in columns
        )

        spark.sql(f"""
            INSERT OVERWRITE TABLE {table}
            PARTITION (source_month = '{month}')
            SELECT {select_columns}
            FROM dim_write_input
        """)


def main():

    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)

    args = parser.parse_args()
    month = args.month

    if not re.fullmatch(
        r"\d{4}(0[1-9]|1[0-2])", month
    ):
        parser.error("Invalid month")

    spark = create_spark("citibike-build-dim-station")

    mapping = None
    dim = None

    try:

        print("[STEP 1/5] Reading DWD")

        trip = (
            spark.table("bike_dw.dwd_trip_detail")
            .where(F.col("source_month") == month)
        )

        trip.createOrReplaceTempView(
            "dq_trip_input"
        )

        print("[STEP 2/5] Building name mapping")

        mapping = (
            spark.sql(
                SQL_PATH.read_text(encoding="utf-8")
            )
            .withColumn(
                "source_month",
                F.lit(month)
            )
            .persist()
        )

        mapping_rows = mapping.count()

        if mapping_rows == 0:
            raise ValueError("Empty station mapping")

        print(f"[DQ] Mapping rows: {mapping_rows}")

        print("[STEP 3/5] Building monthly dimension")

        station_window = Window.partitionBy(
            "station_id"
        )

        rank_window = (
            Window.partitionBy("station_id")
            .orderBy(
                F.col("observation_count").desc(),
                F.col("last_seen").desc(),
                F.col("normalized_name").asc()
            )
        )

        dim = (
            mapping
            .withColumn(
                "station_observation_count",
                F.sum("observation_count")
                .over(station_window)
            )
            .withColumn(
                "name_variant_count",
                F.count("*").over(station_window)
            )
            .withColumn(
                "station_first_seen",
                F.min("first_seen")
                .over(station_window)
            )
            .withColumn(
                "station_last_seen",
                F.max("last_seen")
                .over(station_window)
            )
            .withColumn(
                "rn",
                F.row_number().over(rank_window)
            )
            .where(F.col("rn") == 1)
            .select(
                "station_id",
                F.col("normalized_name")
                 .alias("representative_name"),

                F.col("median_lat")
                 .alias("latitude"),

                F.col("median_lng")
                 .alias("longitude"),

                "station_observation_count",
                "name_variant_count",

                F.col("station_first_seen")
                 .alias("first_seen"),

                F.col("station_last_seen")
                 .alias("last_seen"),

                "source_month"
            )
            .persist()
        )

        print("[STEP 4/5] Validating dimensions")

        map_metrics = mapping.selectExpr(
            "COUNT(*) AS mapping_rows",
            """COUNT(DISTINCT station_id, normalized_name)
               AS unique_keys""",
            """COUNT(DISTINCT station_id)
               AS station_count""",
            """SUM(observation_count)
               AS total_observations"""
        ).first().asDict()

        dim_metrics = dim.selectExpr(
            "COUNT(*) AS total_rows",
            """COUNT(DISTINCT station_id)
               AS unique_station_ids""",
            """SUM(station_observation_count)
               AS total_observations"""
        ).first().asDict()

        print("[DQ] Name map:", map_metrics)
        print("[DQ] Monthly dimension:", dim_metrics)

        if (
            map_metrics["mapping_rows"]
            != map_metrics["unique_keys"]
        ):
            raise ValueError("Duplicate mapping keys")

        if (
            dim_metrics["total_rows"]
            != dim_metrics["unique_station_ids"]
        ):
            raise ValueError("Duplicate station IDs")

        if (
            dim_metrics["total_rows"]
            != map_metrics["station_count"]
        ):
            raise ValueError("Station count mismatch")

        if (
            dim_metrics["total_observations"]
            != map_metrics["total_observations"]
        ):
            raise ValueError(
                "Observation count mismatch"
            )

        print("[STEP 5/5] Writing dimension tables")

        write_partition(
            spark, mapping, MAP_TABLE, month
        )

        write_partition(
            spark, dim, DIM_TABLE, month
        )

        for table, expected in [
            (MAP_TABLE, mapping_rows),
            (DIM_TABLE, dim_metrics["total_rows"])
        ]:

            actual = (
                spark.table(table)
                .where(F.col("source_month") == month)
                .count()
            )

            if actual != expected:
                raise ValueError(
                    f"Published row count mismatch: {table}"
                )

            print(f"[CHECK] {table}: {actual} rows")

        print("[SUCCESS] Station dimensions completed")

    finally:

        if mapping is not None:
            mapping.unpersist()

        if dim is not None:
            dim.unpersist()

        spark.stop()


if __name__ == "__main__":
    main()