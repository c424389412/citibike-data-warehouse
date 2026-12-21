
# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

import argparse
import re

from datetime import date

from pyspark.sql import functions as F

from common.spark_common import create_spark
from common.quality_checks import validate_metrics


WAREHOUSE = "hdfs://hadoop01:9000/bike-dw/warehouse"

DATASETS = {
    "trip": {
        "directory": "dwd_trip_detail",
        "partition_column": "source_month",
        "partition_type": "string"
    },

    "event": {
        "directory": "dwd_station_event",
        "partition_column": "event_date",
        "partition_type": "date"
    }
}


def get_expected_metrics(spark, dataset, month):

    # 骑行明细以ODS记录数为验收依据
    if dataset == "trip":

        rows = (
            spark.table("bike_dw.ods_trip_raw")
            .where(F.col("source_month") == month)
            .count()
        )

        if rows == 0:
            raise ValueError("Empty ODS partition")

        return {
            "total_rows": rows,
            "unique_keys": rows,
            "wrong_month": 0
        }

    # 站点事件以治理后的月度审计为验收依据
    records = (
        spark.table("bike_dw.dq_trip_audit_monthly")
        .where(F.col("source_month") == month)
        .collect()
    )

    audit = {
        r["event_type"]: r.asDict()
        for r in records
    }

    if (
        len(records) != 2
        or set(audit) != {"departure", "arrival"}
    ):
        raise ValueError("Invalid monthly audit")

    departure = audit["departure"]
    arrival = audit["arrival"]

    total = (
        departure["valid_after"]
        + arrival["valid_after"]
    )

    if total <= 0:
        raise ValueError("Empty expected events")

    return {
        "total_rows": total,

        "unique_keys": total,

        "departure_rows": departure["valid_after"],

        "arrival_rows": arrival["valid_after"],

        "repaired_rows": (
            departure["repaired_events"]
            + arrival["repaired_events"]
        ),

        "duration_anomaly_rows": (
            departure["valid_duration_anomaly"]
            + arrival["valid_duration_anomaly"]
        ),

        "wrong_month": 0,
        "invalid_station_ids": 0,
        "invalid_event_dates": 0
    }


def discover_partitions(
    fs, Path, root, config, month
):

    if not fs.isDirectory(Path(root)):
        raise FileNotFoundError(root)

    if not fs.isFile(Path(f"{root}/_SUCCESS")):
        raise ValueError("Candidate write is incomplete")

    partition_column = config["partition_column"]

    prefix = f"{partition_column}="

    values = []

    for item in fs.listStatus(Path(root)):

        if not item.isDirectory():
            continue

        name = item.getPath().getName()

        if not name.startswith(prefix):
            raise ValueError(
                f"Unexpected directory: {name}"
            )

        value = name[len(prefix):]

        if partition_column == "event_date":

            if not re.fullmatch(
                r"\d{4}-\d{2}-\d{2}", value
            ):
                raise ValueError(
                    f"Invalid date partition: {value}"
                )

            # 验证是否为真实合法日期
            date.fromisoformat(value)

        elif value != month:

            raise ValueError(
                f"Unexpected source month: {value}"
            )

        values.append(value)

    values = sorted(values)

    if not values:
        raise ValueError("No candidate partitions")

    if partition_column == "source_month":

        if values != [month]:
            raise ValueError(
                "Expected exactly one month partition"
            )

    return values


def validate_data(df, dataset, month, expected, stage):

    expressions = [
        "COUNT(*) AS total_rows",

        f"""
        COUNT_IF(
            source_month IS NULL
            OR source_month <> '{month}'
        ) AS wrong_month
        """
    ]

    if dataset == "trip":

        expressions.append(
            "COUNT(DISTINCT ride_id) AS unique_keys"
        )

    else:

        expressions.extend([

            """COUNT(DISTINCT ride_id, event_type)
               AS unique_keys""",

            """COUNT_IF(event_type = 'DEPARTURE')
               AS departure_rows""",

            """COUNT_IF(event_type = 'ARRIVAL')
               AS arrival_rows""",

            """COUNT_IF(
                station_id_source = 'repaired_by_name'
            ) AS repaired_rows""",

            """COUNT_IF(duration_anomaly_flag)
               AS duration_anomaly_rows""",

            """COUNT_IF(
                station_id IS NULL
                OR TRIM(station_id) = ''
            ) AS invalid_station_ids""",

            """COUNT_IF(
                event_time IS NULL
                OR event_date IS NULL
                OR NOT (event_date <=> TO_DATE(event_time))
            ) AS invalid_event_dates"""
        ])

    return validate_metrics(
        df=df,
        expressions=expressions,
        expected=expected,
        stage=stage
    )


def describe_properties(spark, statement, section=None):

    properties = {}

    current_section = None

    for row in spark.sql(statement).collect():

        key = (row.col_name or "").strip()
        value = (row.data_type or "").strip()

        if not key:
            continue

        if key.startswith("#"):
            current_section = key
            continue

        if section is not None:
            if current_section != section:
                continue

        if value:
            properties[key] = value

    return properties


def register_table(
    spark, table, target, schema,
    config, partition_values
):

    partition_column = config["partition_column"]

    fields = ",\n".join(

        f"`{field.name}` "
        f"{field.dataType.simpleString()}"

        for field in schema.fields
    )

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            {fields}
        )
        USING PARQUET
        PARTITIONED BY ({partition_column})
        LOCATION '{target}'
    """)

    # 验证正式表的元数据
    properties = describe_properties(
        spark,
        f"DESCRIBE EXTENDED {table}"
    )

    if properties.get("Type") != "EXTERNAL":
        raise RuntimeError("Expected external table")

    if properties.get("Provider", "").lower() != "parquet":
        raise RuntimeError("Expected Parquet table")

    if (
        properties.get("Location", "").rstrip("/")
        != target
    ):
        raise RuntimeError("Unexpected table location")

    # Schema一致性检查
    actual_schema = [
        (f.name, f.dataType.simpleString())
        for f in spark.table(table).schema
    ]

    expected_schema = [
        (f.name, f.dataType.simpleString())
        for f in schema.fields
    ]

    if actual_schema != expected_schema:
        raise ValueError("Published schema mismatch")

    actual_partition_columns = [
        col.name

        for col in spark.catalog.listColumns(table)

        if col.isPartition
    ]

    if actual_partition_columns != [partition_column]:
        raise ValueError("Unexpected partition columns")

    # 注册所有候选分区
    for value in partition_values:

        location = (
            f"{target}/"
            f"{partition_column}={value}"
        )

        spark.sql(f"""
            ALTER TABLE {table}
            ADD IF NOT EXISTS
            PARTITION ({partition_column} = '{value}')
            LOCATION '{location}'
        """)

        # 即使分区此前已经注册，也要验证实际位置
        partition_properties = describe_properties(
            spark,
            f"""
            DESCRIBE EXTENDED {table}
            PARTITION ({partition_column} = '{value}')
            """,
            section="# Detailed Partition Information"
        )

        actual_location = (
            partition_properties.get("Location", "")
            .rstrip("/")
        )

        if actual_location != location:
            raise RuntimeError(
                f"Unexpected partition location: {value}"
            )

    # 检查Hive中登记的完整分区集合
    registered = sorted(
        row[0]

        for row in spark.sql(
            f"SHOW PARTITIONS {table}"
        ).collect()
    )

    expected_partitions = sorted(
        f"{partition_column}={value}"
        for value in partition_values
    )

    if registered != expected_partitions:
        raise ValueError("Registered partitions mismatch")

    spark.catalog.refreshTable(table)

    print(
        f"[CHECK] Registered partitions: "
        f"{len(registered)}"
    )


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "dataset",
        choices=DATASETS.keys()
    )

    parser.add_argument("--month", required=True)

    parser.add_argument(
        "--resume",
        action="store_true"
    )

    args = parser.parse_args()

    dataset = args.dataset
    month = args.month

    if not re.fullmatch(
        r"\d{4}(0[1-9]|1[0-2])", month
    ):
        parser.error("Invalid month")

    config = DATASETS[dataset]

    directory = config["directory"]

    table = f"bike_dw.{directory}"

    staging = (
        f"{WAREHOUSE}/_staging/"
        f"{directory}_{month}"
    )

    target = f"{WAREHOUSE}/{directory}"

    journal = (
        f"{WAREHOUSE}/_staging/"
        f"publish_{dataset}_{month}.pending"
    )

    spark = create_spark(
        f"citibike-publish-dwd-{dataset}"
    )

    try:

        # 1. 检查发布状态
        print("[STEP 1/6] Checking publication state")

        jvm = spark.sparkContext._jvm

        conf = (
            spark.sparkContext
            ._jsc.hadoopConfiguration()
        )

        Path = jvm.org.apache.hadoop.fs.Path

        fs = Path(WAREHOUSE).getFileSystem(conf)

        src_exists = fs.exists(Path(staging))
        dst_exists = fs.exists(Path(target))
        pending = fs.exists(Path(journal))

        table_exists = spark.catalog.tableExists(table)

        print(f"[CHECK] Staging exists: {src_exists}")
        print(f"[CHECK] Target exists: {dst_exists}")
        print(f"[CHECK] Hive table exists: {table_exists}")
        print(f"[CHECK] Pending journal: {pending}")

        if src_exists and dst_exists:
            raise RuntimeError(
                "Both staging and target exist"
            )

        if not src_exists and not dst_exists:
            raise FileNotFoundError(
                "Neither staging nor target exists"
            )

        if args.resume:

            if not pending:
                raise RuntimeError(
                    "No pending publication to resume"
                )

            if src_exists and table_exists:
                raise RuntimeError(
                    "Unexpected table before directory move"
                )

        else:

            if dst_exists or table_exists or pending:
                raise RuntimeError(
                    "Existing publication state; "
                    "inspect before retrying"
                )

        # 2. 识别候选分区及Schema
        print("[STEP 2/6] Discovering partitions")

        candidate = staging if src_exists else target

        partition_values = discover_partitions(
            fs, Path, candidate, config, month
        )

        print(
            f"[CHECK] Candidate partitions: "
            f"{len(partition_values)}"
        )

        print(
            f"[CHECK] Partition range: "
            f"{partition_values[0]} ~ "
            f"{partition_values[-1]}"
        )

        # DATE分区需要启用类型推断
        spark.conf.set(

            "spark.sql.sources."
            "partitionColumnTypeInference.enabled",

            "true" if dataset == "event" else "false"
        )

        candidate_df = spark.read.parquet(candidate)

        schema = candidate_df.schema

        partition_column = config["partition_column"]

        if (
            schema[partition_column]
            .dataType.simpleString()

            != config["partition_type"]
        ):
            raise ValueError("Partition type mismatch")

        if (
            schema["source_month"]
            .dataType.simpleString() != "string"
        ):
            raise ValueError("source_month must be STRING")

        # 3. 移动前验证候选数据
        print("[STEP 3/6] Validating candidate data")

        expected = get_expected_metrics(
            spark, dataset, month
        )

        print("[DQ] Expected metrics:", expected)

        validate_data(
            candidate_df,
            dataset,
            month,
            expected,
            f"Candidate {dataset} {month}"
        )

        # 4. 发布物理目录
        print("[STEP 4/6] Publishing HDFS directory")

        if src_exists:

            if not pending:

                stream = fs.create(
                    Path(journal),
                    False
                )

                stream.close()

            if fs.exists(Path(target)):
                raise FileExistsError(target)

            if not fs.rename(
                Path(staging),
                Path(target)
            ):
                raise RuntimeError("HDFS rename failed")

            print("[CHECK] HDFS rename completed")

        else:

            print(
                "[RESUME] HDFS rename already completed"
            )

        # 5. 发布Hive元数据
        print("[STEP 5/6] Registering Hive metadata")

        register_table(
            spark,
            table,
            target,
            schema,
            config,
            partition_values
        )

        # 6. 通过正式表再次验收
        print("[STEP 6/6] Validating published table")

        published = spark.table(table)

        validate_data(
            published,
            dataset,
            month,
            expected,
            f"Published {dataset} {month}"
        )

        if not fs.delete(Path(journal), False):
            raise RuntimeError(
                "Failed to clear pending journal"
            )

        print(
            f"[SUCCESS] DWD {dataset} "
            f"publication completed"
        )

    except Exception:

        print(
            "[ERROR] Publication failed; "
            "inspect state before retrying"
        )

        raise

    finally:

        spark.stop()


if __name__ == "__main__":
    main()