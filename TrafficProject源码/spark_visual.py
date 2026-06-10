from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("TrafficVisual") \
    .master("local[2]") \
    .enableHiveSupport() \
    .getOrCreate()

# 大数据分析：卡口流量统计
df = spark.sql("use traffic")
df = spark.sql("""
    select sensor, count(*) as cnt 
    from traffic 
    group by sensor 
    order by cnt desc
""")

# 保存分析结果到 HDFS → 这就是大数据可视化数据源
df.coalesce(1).write \
  .mode("overwrite") \
  .option("header", "true") \
  .csv("/traffic/result")

df.show()
spark.stop()
