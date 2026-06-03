from pyspark.sql import SparkSession
from delta.tables import DeltaTable

builder = SparkSession.builder \
    .appName("IncrementalMarketMerge") \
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

# Read incremental updates
updates_df = spark.read.csv(
    "/data/raw/market_price_updates.csv",
    header=True,
    inferSchema=True
)

print("===== INCREMENTAL DATA =====")
updates_df.show()

# Existing Delta table
delta_table = DeltaTable.forPath(
    spark,
    "s3a://lakehouse/silver/validated_market_prices"
)

# MERGE condition
delta_table.alias("target").merge(
    updates_df.alias("source"),
    """
    target.trade_date = source.trade_date
    AND target.symbol = source.symbol
    """
).whenMatchedUpdate(set={
    "open_price": "source.open_price",
    "close_price": "source.close_price",
    "volume": "source.volume"
}).whenNotMatchedInsert(values={
    "trade_date": "source.trade_date",
    "symbol": "source.symbol",
    "open_price": "source.open_price",
    "close_price": "source.close_price",
    "volume": "source.volume"
}).execute()

print("===== MERGE COMPLETED =====")

# Read final table
final_df = spark.read.format("delta") \
    .load("s3a://lakehouse/silver/validated_market_prices")

final_df.show()

spark.stop()