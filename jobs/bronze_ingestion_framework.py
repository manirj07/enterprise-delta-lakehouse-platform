import json

from pyspark.sql import SparkSession

builder = SparkSession.builder \
    .appName("BronzeIngestionFramework") \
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

# Load ingestion config
with open("/opt/spark/work-dir/configs/bronze_config.json") as f:
    configs = json.load(f)

# Process each dataset
for config in configs:

    table_name = config["table_name"]
    source_file = config["source_file"]
    target_path = config["target_path"]

    print(f"===== Processing {table_name} =====")

    df = spark.read.csv(
        source_file,
        header=True,
        inferSchema=True
    )

    df.show()

    df.write.format("delta") \
        .mode("overwrite") \
        .save(target_path)

    print(f"{table_name} loaded successfully")

spark.stop()