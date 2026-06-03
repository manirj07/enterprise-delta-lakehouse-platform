from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    round
)

builder = SparkSession.builder \
    .appName("MLFeaturePipeline") \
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

# Read Gold analytics table
gold_df = spark.read.format("delta") \
    .load("s3a://lakehouse/gold/portfolio_valuation")

print("===== GOLD ANALYTICS DATA =====")
gold_df.show()

# Feature 1: Price Movement %
feature_df = gold_df.withColumn(
    "price_movement_pct",
    round(
        (
            (col("close_price") - col("open_price"))
            / col("open_price")
        ) * 100,
        2
    )
)

# Feature 2: Portfolio Exposure
feature_df = feature_df.withColumn(
    "portfolio_exposure",
    round(
        col("market_value") / 100000,
        4
    )
)

# Feature 3: Volume In Millions
feature_df = feature_df.withColumn(
    "volume_millions",
    round(
        col("volume") / 1000000,
        2
    )
)

# Select ML feature columns
feature_df = feature_df.select(
    "portfolio_id",
    "symbol",
    "trade_date",
    "sector",
    "market_value",
    "price_movement_pct",
    "portfolio_exposure",
    "volume_millions"
)

print("===== ML FEATURE DATASET =====")
feature_df.show()

# Write feature dataset
feature_df.write.format("delta") \
    .mode("overwrite") \
    .partitionBy("trade_date") \
    .save("s3a://lakehouse/gold/ml_features")

print("ML feature pipeline completed")

spark.stop()