import json

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

builder = SparkSession.builder \
    .appName("GoldTransformationFramework") \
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

# Load Gold config
with open("/opt/spark/work-dir/configs/gold_config.json") as f:
    configs = json.load(f)

# Read Silver tables
market_df = spark.read.format("delta") \
    .load("s3a://lakehouse/silver/market_prices")

portfolio_df = spark.read.format("delta") \
    .load("s3a://lakehouse/silver/portfolio_holdings")

company_df = spark.read.format("delta") \
    .load("s3a://lakehouse/silver/company_reference")

print("===== MARKET DATA =====")
market_df.show()

print("===== PORTFOLIO DATA =====")
portfolio_df.show()

# Join datasets
gold_df = portfolio_df.join(
    market_df,
    "symbol"
).join(
    company_df,
    "symbol"
)

# Calculate market value
gold_df = gold_df.withColumn(
    "market_value",
    col("quantity") * col("close_price")
)

# Select business columns
gold_df = gold_df.select(
    "portfolio_id",
    "symbol",
    "company_name",
    "sector",
    "quantity",
    "open_price",
    "close_price",
    "volume",
    "market_value",
    "trade_date"
)

print("===== GOLD ANALYTICS DATA =====")
gold_df.show()

# Write Gold table
for config in configs:

    gold_path = config["gold_path"]

    gold_df.write.format("delta") \
        .mode("overwrite") \
        .partitionBy("trade_date") \
        .save(gold_path)

print("Gold analytics table created")

spark.stop()