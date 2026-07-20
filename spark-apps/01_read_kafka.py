"""
01_read_kafka.py — Prove Spark can read the Kafka stream.

This does NOT parse or split anything yet. It connects to Kafka, reads the
patient-vitals topic, and prints raw messages to the console so we can confirm
the connection works before adding schema and splitting logic.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# SparkSession is your entry point to Spark. In local mode this also starts
# a local Spark runtime inside this process.
spark = SparkSession.builder.appName("read-kafka").getOrCreate()

# Quiet down Spark's very verbose logging so we can actually see our output.
spark.sparkContext.setLogLevel("WARN")

# Read from Kafka as a STREAM (readStream, not read).
# - kafka.bootstrap.servers: where the broker is
# - subscribe: which topic to read
# - startingOffsets=earliest: read from the beginning of the topic so we see
#   existing messages, not just new ones. In production you'd usually use
#   "latest", but "earliest" is better for learning.
df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "patient-vitals")
    .option("startingOffsets", "earliest")
    .load()
)

# Kafka gives every message as raw bytes in a fixed set of columns:
# key, value, topic, partition, offset, timestamp, ...
# The key and value are binary, so we cast them to strings to read them.
readable = df.select(
    col("key").cast("string").alias("key"),
    col("value").cast("string").alias("value"),
    col("partition"),
    col("offset"),
)

# writeStream starts the streaming query. The "console" sink prints each
# micro-batch to the terminal. truncate=false so we see the full JSON.
query = (
    readable.writeStream
    .format("console")
    .option("truncate", "false")
    .start()
)

query.awaitTermination()