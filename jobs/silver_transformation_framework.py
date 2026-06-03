import json

from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp

builder = SparkSession.builder \
    .appName("SilverTransformationFramework") \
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

# Load Silver config
with open("/opt/spark/work-dir/configs/silver_config.json") as f:
    configs = json.load(f)

for config in configs:

    table_name = config["table_name"]
    bronze_path = config["bronze_path"]
    silver_path = config["silver_path"]
    partition_column = config["partition_column"]

    print(f"===== Processing {table_name} =====")

    # Read Bronze Delta
    df = spark.read.format("delta").load(bronze_path)

    print("Bronze Count:", df.count())

    # Remove duplicates
    df = df.dropDuplicates()

    # Remove rows with nulls
    df = df.na.drop()

    # Add audit timestamp
    df = df.withColumn(
        "ingestion_timestamp",
        current_timestamp()
    )

    print("Silver Count:", df.count())

    df.show()

    # Write Silver Delta
    df.write.format("delta") \
        .mode("overwrite") \
        .partitionBy(partition_column) \
        .save(silver_path)

    print(f"{table_name} Silver table created")

spark.stop()