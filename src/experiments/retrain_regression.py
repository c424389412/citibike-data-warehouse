"""Train both real feature versions in separate Hive/HDFS outputs."""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import SparkSession
from forecast.training import train

def local_spark(name):
    s = (SparkSession.builder.appName(name)
         .config('spark.sql.session.timeZone', 'America/New_York')
         .config('spark.sql.sources.partitionColumnTypeInference.enabled', 'false')
         .enableHiveSupport().getOrCreate())
    if s.sparkContext.master != 'local[2]':
        s.stop()
        raise RuntimeError('Expected isolated local[2] Spark')
    assert s.sparkContext._jsc.hadoopConfiguration().get('hive.metastore.uris') == 'thrift://hive-metastore.hive-test-net:9083'
    s.sparkContext.setLogLevel('WARN')
    return s

if __name__ == '__main__':
    tag, version = sys.argv[1:]
    assert version in ('v1', 'b202502')
    train(None if version == 'v1' else version, regression_tag=tag, spark_factory=local_spark)
    print('[SUCCESS] Isolated retraining:', version, tag)
