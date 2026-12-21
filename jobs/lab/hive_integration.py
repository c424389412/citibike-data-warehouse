from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Bike-Hive-Integration")
    .enableHiveSupport()
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 1. 查询已有Hive数据库
spark.sql("SHOW DATABASES").show()

# 2. 创建测试数据库
spark.sql("""
    CREATE DATABASE IF NOT EXISTS lab_dw
""")

# 3. 创建测试表
spark.sql("""
    CREATE TABLE IF NOT EXISTS lab_dw.spark_station_test (
        station_id STRING,
        station_name STRING,
        capacity INT
    )
    USING PARQUET
""")

# 4. 写入模拟站点数据
spark.sql("""
    INSERT OVERWRITE TABLE lab_dw.spark_station_test
    VALUES
        ('A', 'Station A', 30),
        ('B', 'Station B', 50),
        ('C', 'Station C', 40)
""")

# 5. 查询表中的数据
spark.sql("""
    SELECT *
    FROM lab_dw.spark_station_test
    ORDER BY station_id
""").show()

# 6. 统计站点数量及总容量
spark.sql("""
    SELECT
        COUNT(*) AS station_count,
        SUM(capacity) AS total_capacity
    FROM lab_dw.spark_station_test
""").show()

spark.stop()