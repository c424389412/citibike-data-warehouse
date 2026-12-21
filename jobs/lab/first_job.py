from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Bike-Station-Count") \
    .getOrCreate()

sc = spark.sparkContext
sc.setLogLevel("WARN")

# 1. 模拟8条共享单车骑行记录
data = ["A", "B", "A", "C", "B", "A", "C", "B"]

# 2. 将数据划分为4个分区
rdd = sc.parallelize(data, 4)

# 3. 将每条记录转换成键值对
pairs = rdd.map(lambda station: (station, 1))

# 4. 按照站点编号聚合
counts = pairs.reduceByKey(
    lambda a, b: a + b,
    numPartitions=2
)

# 5. 执行计算并返回结果
result = counts.collect()

print("\n===== Station Trip Count =====")

for station, count in sorted(result):
    print(station, count)

spark.stop()