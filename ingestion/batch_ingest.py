"""Spark JDBC: reads PostgreSQL tables and writes date-partitioned Parquet to MinIO."""
import os

from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import to_date, col

load_dotenv()

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_USER = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_PASS = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")

spark = (
    SparkSession.builder.appName("feature-store-batch-ingest")
    .config(
        "spark.jars.packages",
        "org.postgresql:postgresql:42.7.0,org.apache.hadoop:hadoop-aws:3.3.4",
    )
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
    .config("spark.hadoop.fs.s3a.access.key", MINIO_USER)
    .config("spark.hadoop.fs.s3a.secret.key", MINIO_PASS)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

JDBC_URL = "jdbc:postgresql://localhost:5432/featurestore"
JDBC_OPTS = {"user": "feast", "password": "feast123", "driver": "org.postgresql.Driver"}

users = spark.read.jdbc(JDBC_URL, "users", properties=JDBC_OPTS)
products = spark.read.jdbc(JDBC_URL, "products", properties=JDBC_OPTS)
txns = spark.read.jdbc(JDBC_URL, "transactions", properties=JDBC_OPTS)

enriched = (
    txns.join(users, "user_id")
    .join(products, "product_id")
    .withColumn("event_date", to_date(col("timestamp")))
)

(
    enriched.write.partitionBy("event_date")
    .mode("append")
    .parquet("s3a://feature-store-offline/raw/transactions/")
)

print(f"Ingested {txns.count():,} transactions to MinIO")
spark.stop()
