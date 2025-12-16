# spark_streaming.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, current_timestamp, date_format
from pyspark.sql.types import StructType, StringType, DoubleType

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "rides.events"

# Local output (parquet) - change if you want S3 later
OUTPUT_PATH = "data/raw/"

# Build SparkSession
spark = SparkSession.builder \
    .appName("RideStreaming") \
    .config("spark.sql.streaming.schemaInference", "true") \
    .config("spark.sql.shuffle.partitions", "3") \
    .getOrCreate()

# Schema that matches producer payload
schema = StructType() \
    .add("driver_id", StringType()) \
    .add("event_type", StringType()) \
    .add("latitude", DoubleType()) \
    .add("longitude", DoubleType()) \
    .add("speed", DoubleType()) \
    .add("timestamp", StringType())

# Read from Kafka
raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
    .option("subscribe", TOPIC) \
    .option("startingOffsets", "latest") \
    .load()

# Parse JSON value
json_df = raw_df.selectExpr("CAST(value AS STRING) AS json_str") \
    .select(from_json(col("json_str"), schema).alias("data")) \
    .select("data.*")

# Cast timestamp and add partition columns
events = json_df \
    .withColumn("event_ts", to_timestamp(col("timestamp"))) \
    .withColumn("proc_ts", current_timestamp()) \
    .withColumn("date", date_format(col("event_ts"), "yyyy-MM-dd")) \
    .withColumn("hour", date_format(col("event_ts"), "HH"))

# Write parquet partitioned by date/hour
query = events.writeStream \
    .format("parquet") \
    .option("path", OUTPUT_PATH) \
    .option("checkpointLocation", "data/checkpoints/ride_streaming_ckpt/") \
    .partitionBy("date", "hour") \
    .outputMode("append") \
    .start()

print("Spark streaming started. Writing parquet to:", OUTPUT_PATH)
query.awaitTermination()
