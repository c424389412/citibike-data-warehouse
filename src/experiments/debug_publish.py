
# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

from common.spark_common import create_spark


def main():

    spark = create_spark("debug-publish")

    try:

        table = "bike_dw.dwd_station_event"

        print("\n=== 1. Registered partitions ===")

        spark.sql(
            f"SHOW PARTITIONS {table}"
        ).show(50, truncate=False)

        print("\n=== 2. Partition metadata ===")

        spark.sql(f"""
            DESCRIBE EXTENDED {table}
            PARTITION (
                event_date = '2024-12-30'
            )
        """).show(100, truncate=False)

        print("\n=== 3. HDFS publication state ===")

        jvm = spark.sparkContext._jvm

        conf = (
            spark.sparkContext._jsc
            .hadoopConfiguration()
        )

        Path = jvm.org.apache.hadoop.fs.Path

        root = (
            "hdfs://hadoop01:9000"
            "/bike-dw/warehouse"
        )

        fs = Path(root).getFileSystem(conf)

        paths = {
            "staging": (
                f"{root}/_staging/"
                "dwd_station_event_202501"
            ),
            "target": (
                f"{root}/dwd_station_event"
            ),
            "pending": (
                f"{root}/_staging/"
                "publish_event_202501.pending"
            ),
            "first_partition": (
                f"{root}/dwd_station_event/"
                "event_date=2024-12-30"
            )
        }

        for name, path in paths.items():
            print(
                f"{name}: "
                f"{fs.exists(Path(path))}"
            )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()