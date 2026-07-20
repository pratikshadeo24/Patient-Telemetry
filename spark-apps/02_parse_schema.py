"""
02_parse_schema.py — Parse the Kafka JSON into typed columns.

Step 1 read raw strings. Now we define an explicit schema and use from_json
to turn the JSON string in `value` into real columns we can compute on.
Spark cannot infer a schema on a stream (a stream never ends, so there's no
finite sample to infer from), so we declare it by hand.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType
)

spark = SparkSession.builder.appName("parse-schema").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# The explicit schema: one StructField per key in your producer's JSON,
# with the type Spark should parse it as. This must match what the producer
# actually sends.
vitals_schema = StructType([
    StructField("patient_id",         StringType(),  True),
    StructField("heart_rate",         IntegerType(), True),
    StructField("blood_pressure_sys", IntegerType(), True),
    StructField("oxygen_saturation",  IntegerType(), True),
    StructField("room",               StringType(),  True),
    StructField("timestamp",          StringType(),  True),
    StructField("doctor_shift_notes", StringType(),  True),
])

df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "patient-vitals")
    .option("startingOffsets", "earliest")
    .load()
)

# from_json parses the JSON string into a single struct column using our schema.
# Then .select("data.*") explodes that struct into one column per field.
parsed = (
    df.select(from_json(col("value").cast("string"), vitals_schema).alias("data"))
      .select("data.*")
)

query = (
    parsed.writeStream
    .format("console")
    .option("truncate", "false")
    .start()
)

query.awaitTermination()