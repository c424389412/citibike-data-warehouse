
# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

import argparse
import re
from pathlib import Path

from pyspark.sql import functions as F

from common.spark_common import create_spark


PROJECT_ROOT = Path(__file__).resolve().parents[2]

SQL_PATH = PROJECT_ROOT / "sql/dwd/dq_station_mapping.sql"


def main():

    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)
    args = parser.parse_args()

    month = args.month

    if not re.fullmatch(r"\d{4}(0[1-9]|1[0-2])", month):
        parser.error("Invalid month")

    spark = create_spark("citibike-dq-station-mapping")

    mapping = None

    try:

        print("[STEP 1/5] Reading DWD")

        trip_df = (
            spark.table("bike_dw.dwd_trip_detail")
            .where(F.col("source_month") == month)
        )

        trip_df.createOrReplaceTempView("dq_trip_input")

        print("[STEP 2/5] Building station mapping")

        mapping = spark.sql(
            SQL_PATH.read_text(encoding="utf-8")
        ).persist()

        mapping.createOrReplaceTempView(
            "dq_station_mapping"
        )

        mapping_rows = mapping.count()

        print(f"[DQ] mapping_rows: {mapping_rows}")

        if mapping_rows == 0:
            raise ValueError("Empty station mapping")

        spark.sql("""
            SELECT
                COUNT(DISTINCT station_id)
                    AS unique_station_ids,

                COUNT(DISTINCT normalized_name)
                    AS unique_station_names,

                SUM(observation_count)
                    AS total_observations

            FROM dq_station_mapping
        """).show(truncate=False)

        print("[STEP 3/5] Checking ID-to-name mapping")

        spark.sql("""
            SELECT
                COUNT(*) AS station_ids_with_multiple_names

            FROM (
                SELECT station_id
                FROM dq_station_mapping
                GROUP BY station_id
                HAVING COUNT(*) > 1
            )
        """).show()

        spark.sql("""
            SELECT
                station_id,

                COUNT(*) AS name_count,

                SORT_ARRAY(
                    COLLECT_SET(normalized_name)
                ) AS names

            FROM dq_station_mapping

            GROUP BY station_id

            HAVING COUNT(*) > 1

            ORDER BY name_count DESC, station_id

            LIMIT 10
        """).show(truncate=False)

        print("[STEP 4/5] Checking name-to-ID mapping")

        spark.sql("""
            SELECT
                COUNT(*) AS names_with_multiple_ids

            FROM (
                SELECT normalized_name
                FROM dq_station_mapping
                GROUP BY normalized_name
                HAVING COUNT(*) > 1
            )
        """).show()

        spark.sql("""
            SELECT
                normalized_name,

                COUNT(*) AS id_count,

                SORT_ARRAY(
                    COLLECT_SET(station_id)
                ) AS station_ids

            FROM dq_station_mapping

            GROUP BY normalized_name

            HAVING COUNT(*) > 1

            ORDER BY id_count DESC, normalized_name

            LIMIT 10
        """).show(truncate=False)

        print("[STEP 5/5] Evaluating missing ID candidates")

        spark.sql("""
            WITH name_index AS (

                SELECT
                    normalized_name,

                    COUNT(*) AS candidate_count,

                    SORT_ARRAY(
                        COLLECT_SET(station_id)
                    ) AS candidate_ids

                FROM dq_station_mapping

                GROUP BY normalized_name
            ),

            missing_arrivals AS (

                SELECT
                    ride_id,

                    LOWER(
                        REGEXP_REPLACE(
                            TRIM(end_station_name),
                            '\\\\s+',
                            ' '
                        )
                    ) AS normalized_name

                FROM dq_trip_input

                WHERE end_station_missing
                  AND end_station_name IS NOT NULL
                  AND TRIM(end_station_name) <> ''
            ),

            matched AS (

                SELECT
                    m.ride_id,
                    m.normalized_name,

                    COALESCE(
                        n.candidate_count,
                        0
                    ) AS candidate_count,

                    n.candidate_ids

                FROM missing_arrivals m

                LEFT JOIN name_index n
                    ON m.normalized_name = n.normalized_name
            )

            SELECT
                CASE
                    WHEN candidate_count = 0
                        THEN 'no_match'

                    WHEN candidate_count = 1
                        THEN 'unique_candidate'

                    ELSE 'ambiguous'
                END AS match_status,

                COUNT(*) AS order_count

            FROM matched

            GROUP BY
                CASE
                    WHEN candidate_count = 0
                        THEN 'no_match'

                    WHEN candidate_count = 1
                        THEN 'unique_candidate'

                    ELSE 'ambiguous'
                END

            ORDER BY match_status

        """).show(truncate=False)

        print("[SUCCESS] Station mapping profile completed")

    finally:

        if mapping is not None:
            mapping.unpersist()

        spark.stop()


if __name__ == "__main__":
    main()