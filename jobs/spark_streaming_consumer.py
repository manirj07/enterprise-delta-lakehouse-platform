from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StringType, DoubleType, IntegerType

builder = SparkSession.builder \
    .appName("KafkaStreamingConsumer") \
    .master("local[*]") \
    .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension"
    ) \
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    ) \
    .config(
        "spark.hadoop.fs.s3a.endpoint",
        "http://minio:9000"
    ) \
    .config(
        "spark.hadoop.fs.s3a.access.key",
        "admin"
    ) \
    .config(
        "spark.hadoop.fs.s3a.secret.key",
        "password123"
    ) \
    .config(
        "spark.hadoop.fs.s3a.path.style.access",
        "true"
    ) \
    .config(
        "spark.hadoop.fs.s3a.impl",
        "org.apache.hadoop.fs.s3a.S3AFileSystem"
    )

spark = builder.getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Schema for Kafka JSON messages
schema = StructType() \
    .add("symbol", StringType()) \
    .add("price", DoubleType()) \
    .add("volume", IntegerType())

# Read Kafka stream
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "market-data") \
    .option("startingOffsets", "latest") \
    .load()

# Convert Kafka binary to string
json_df = kafka_df.selectExpr(
    "CAST(value AS STRING)"
)

# Parse JSON
parsed_df = json_df.select(
    from_json(
        col("value"),
        schema
    ).alias("data")
).select("data.*")

print("===== STREAMING MARKET DATA =====")

# Write to console
console_query = parsed_df.writeStream \
    .format("console") \
    .outputMode("append") \
    .start()

# Write streaming Delta table
delta_query = parsed_df.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option(
        "checkpointLocation",
        "s3a://lakehouse/checkpoints/market_stream"
    ) \
    .start("s3a://lakehouse/bronze/streaming_market_data")

# Keep stream alive
spark.streams.awaitAnyTermination()