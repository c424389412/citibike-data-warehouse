
# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

from pyspark.sql import SparkSession


def create_spark(app_name):
    spark = (
        SparkSession.builder
        .appName(app_name)
        .config(
            "spark.sql.session.timeZone",
            "America/New_York"
        )
        .config(
            "spark.sql.sources.partitionColumnTypeInference.enabled",
            "false"
        )
        .enableHiveSupport()
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # 检查Spark计算集群
    master = spark.sparkContext.master

    # 检查实际使用的Hive连接配置
    metastore = (
        spark.sparkContext
        ._jsc.hadoopConfiguration()
        .get("hive.metastore.uris")
    )

    hive_version = spark.conf.get(
        "spark.sql.hive.metastore.version"
    )

    print(f"Spark Master: {master}")
    print(f"Hive Metastore: {metastore}")
    print(f"Hive Client Version: {hive_version}")

    if (
        master != "spark://spark-master:7077"
        or metastore != "thrift://hive-metastore.hive-test-net:9083"
        or hive_version != "3.1.3"
    ):
        spark.stop()
        raise RuntimeError(
            "Spark cluster or Hive configuration is incorrect"
        )

    return spark