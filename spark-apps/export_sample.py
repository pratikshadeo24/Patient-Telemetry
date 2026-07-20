"""
export_sample.py — One-off: read the vitals Parquet the splitter produced
and write a single CSV to pull into Snowflake for our first manual load.
"""
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("export-sample").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet("/opt/spark/apps/output/vitals")

# coalesce(1) forces a single output file instead of many part-files,
# so it's easy to grab one CSV. header=true writes column names as row 1.
(df.coalesce(1)
   .write.mode("overwrite")
   .option("header", "true")
   .csv("/opt/spark/apps/output/vitals_csv"))

print(f"exported {df.count()} rows")
spark.stop()