"""
PySpark feature engineering.
Loads raw transactions from PostgreSQL via psycopg2 (no JDBC JAR needed),
computes 30-day and 7-day window aggregations, writes Feast-compatible
Parquet files to /opt/data/features/ (mounted to ./data/features/ on the host).
"""
import os
import time

import psycopg2
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from dotenv import load_dotenv

load_dotenv()

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
OUTPUT_BASE = os.getenv("OUTPUT_BASE", "/opt/data/features")

spark = (
    SparkSession.builder
    .appName("feature-engineering")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

t_start = time.time()

# ── Load transactions from PostgreSQL via psycopg2 (no JDBC JAR required) ────
print(f"Connecting to PostgreSQL at {POSTGRES_HOST}...")
conn = psycopg2.connect(
    f"postgresql://feast:feast123@{POSTGRES_HOST}:5432/featurestore"
)

txns_pd = pd.read_sql("""
    SELECT
        t.txn_id,
        t.user_id,
        t.product_id,
        t.amount,
        t.channel,
        t.timestamp,
        p.category
    FROM transactions t
    JOIN products p USING (product_id)
    WHERE t.timestamp >= NOW() - INTERVAL '90 days'
""", conn)
conn.close()

print(f"Loaded {len(txns_pd):,} transactions from PostgreSQL")

txns = spark.createDataFrame(txns_pd)

now_ts = F.current_timestamp()
cutoff_30d = F.unix_timestamp(now_ts) - (30 * 86400)
cutoff_7d  = F.unix_timestamp(now_ts) - (7  * 86400)

txns_30d = txns.filter(F.unix_timestamp("timestamp") >= cutoff_30d)
txns_7d  = txns.filter(F.unix_timestamp("timestamp") >= cutoff_7d)

# ── User features ─────────────────────────────────────────────────────────────
user_30d = txns_30d.groupBy("user_id").agg(
    F.count("txn_id").alias("purchase_count_30d"),
    F.sum("amount").cast("float").alias("total_spend_30d"),
    F.avg("amount").cast("float").alias("avg_order_value_30d"),
    F.countDistinct("category").alias("unique_categories_30d"),
    F.max("timestamp").alias("last_purchase_ts"),
)

user_7d = txns_7d.groupBy("user_id").agg(
    F.count("txn_id").alias("purchase_count_7d"),
    F.sum("amount").cast("float").alias("total_spend_7d"),
)

user_features = (
    user_30d.join(user_7d, "user_id", "left")
    .withColumn("days_since_purchase",
                F.datediff(now_ts, F.col("last_purchase_ts")).cast("long"))
    .withColumn("purchase_count_30d",   F.col("purchase_count_30d").cast("long"))
    .withColumn("unique_categories_30d", F.col("unique_categories_30d").cast("long"))
    .withColumn("purchase_count_7d",
                F.coalesce(F.col("purchase_count_7d"), F.lit(0)).cast("long"))
    .withColumn("total_spend_7d",
                F.coalesce(F.col("total_spend_7d"), F.lit(0.0)).cast("float"))
    .withColumn("event_timestamp", now_ts)
    .drop("last_purchase_ts")
)

# ── Product features ──────────────────────────────────────────────────────────
product_features = (
    txns_30d.groupBy("product_id").agg(
        F.count("txn_id").alias("purchase_count_30d"),
        F.avg("amount").cast("float").alias("avg_sale_price"),
        F.stddev("amount").cast("float").alias("price_stddev"),
        F.countDistinct("user_id").alias("unique_buyers_30d"),
    )
    .withColumn("purchase_count_30d", F.col("purchase_count_30d").cast("long"))
    .withColumn("unique_buyers_30d",  F.col("unique_buyers_30d").cast("long"))
    .withColumn("event_timestamp", now_ts)
)

# ── Write Feast-compatible Parquet to mounted volume ─────────────────────────
user_out = os.path.join(OUTPUT_BASE, "user_features")
prod_out  = os.path.join(OUTPUT_BASE, "product_features")

user_features.write.mode("overwrite").parquet(user_out)
product_features.write.mode("overwrite").parquet(prod_out)

runtime = time.time() - t_start
n_users    = user_features.count()
n_products = product_features.count()

print(f"User features:    {n_users:,} rows  → {user_out}")
print(f"Product features: {n_products:,} rows  → {prod_out}")
print(f"Runtime: {runtime:.1f}s")

# ── Write runtime metric to PostgreSQL for Grafana ────────────────────────────
try:
    db = psycopg2.connect(
        f"postgresql://feast:feast123@{POSTGRES_HOST}:5432/featurestore"
    )
    cur = db.cursor()
    for fv in ["user_features", "product_features"]:
        cur.execute(
            "INSERT INTO feature_metrics(feature_view, metric_name, metric_value)"
            " VALUES (%s,%s,%s)",
            (fv, "computation_runtime_seconds", runtime),
        )
    db.commit()
    cur.close()
    db.close()
except Exception as e:
    print(f"Warning: could not write metrics: {e}")

spark.stop()
