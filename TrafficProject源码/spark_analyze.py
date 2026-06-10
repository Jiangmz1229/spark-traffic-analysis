from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("TrafficAnalyze") \
    .master("local[2]") \
    .enableHiveSupport() \
    .getOrCreate()

df = spark.sql("select * from traffic.traffic")
df.groupBy("sensor").count().orderBy("count",ascending=False).show()
spark.stop()
