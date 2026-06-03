from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp

builder = SparkSession.builder \
    .appName("DataQualityFramework") \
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

# Read Bronze Market Data
df = spark.read.format("delta") \
    .load("s3a://lakehouse/bronze/market_prices")

print("===== RAW BRONZE DATA =====")
df.show()

# VALID RECORDS
valid_df = df.filter(
    (col("symbol").isNotNull()) &
    (col("open_price") > 0) &
    (col("close_price") > 0) &
    (col("volume") > 0)
)

# INVALID RECORDS
invalid_df = df.filter(
    (col("symbol").isNull()) |
    (col("open_price") <= 0) |
    (col("close_price") <= 0) |
    (col("volume") <= 0)
)

# Add audit timestamp
valid_df = valid_df.withColumn(
    "validation_timestamp",
    current_timestamp()
)

invalid_df = invalid_df.withColumn(
    "validation_timestamp",
    current_timestamp()
)

print("===== VALID DATA =====")
valid_df.show()

print("===== INVALID DATA =====")
invalid_df.show()

print("Valid Count:", valid_df.count())
print("Invalid Count:", invalid_df.count())

# Write VALID Silver Data
valid_df.write.format("delta") \
    .mode("overwrite") \
    .save("s3a://lakehouse/silver/validated_market_prices")

# Write INVALID Quarantine Data
invalid_df.write.format("delta") \
    .mode("overwrite") \
    .save("s3a://lakehouse/quarantine/market_prices")

print("Validation framework completed")

spark.stop()