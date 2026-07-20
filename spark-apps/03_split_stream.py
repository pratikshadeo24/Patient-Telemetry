"""
03_split_stream.py — Split one Kafka stream into two typed outputs.

Vitals (numbers) are written to Parquet; doctor notes (text) to JSON.
Both land in local folders for now — later these become Snowflake (via GCS)
and a Databricks Delta table. The point of this step is the SPLIT itself and
the foreachBatch pattern that makes one stream write to two sinks.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType
)

spark = SparkSession.builder.appName("split-stream").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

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

parsed = (
    df.select(from_json(col("value").cast("string"), vitals_schema).alias("data"))
      .select("data.*")
)


def write_both(batch_df, batch_id):
    """Runs once per micro-batch. batch_df is an ordinary DataFrame, so inside
    here we're in normal batch-Spark and can write to two sinks."""

    # Cache: we use batch_df twice (two writes), so caching avoids recomputing
    # the whole parse from Kafka a second time.
    batch_df.persist()

    # Stream 1 — numeric vitals. Drop the text column entirely.
    vitals = batch_df.select(
        "patient_id", "heart_rate", "blood_pressure_sys",
        "oxygen_saturation", "room", "timestamp",
    )
    vitals.write.mode("append").parquet("/opt/spark/apps/output/vitals")

    # Stream 2 — doctor notes. Keep only id, timestamp, and the text.
    notes = batch_df.select("patient_id", "timestamp", "doctor_shift_notes")
    notes.write.mode("append").json("/opt/spark/apps/output/notes")

    batch_df.unpersist()
    print(f"batch {batch_id}: wrote {batch_df.count()} rows to both sinks")


query = (
    parsed.writeStream
    .foreachBatch(write_both)
    # Checkpoint: Spark records here which Kafka offsets it has processed, so
    # after a restart it resumes exactly where it left off instead of
    # reprocessing or losing data. Every production stream needs one.
    .option("checkpointLocation", "/opt/spark/apps/checkpoints/split")
    .start()
)

query.awaitTermination()