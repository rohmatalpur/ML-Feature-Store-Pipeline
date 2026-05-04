"""Seeds feature_metrics with 7 days of synthetic data for Grafana visualization."""
import os
import random
from datetime import datetime, timedelta, timezone

import psycopg2
from dotenv import load_dotenv

load_dotenv()

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
random.seed(0)

conn = psycopg2.connect(f"postgresql://feast:feast123@{POSTGRES_HOST}:5432/featurestore")
cur = conn.cursor()

now = datetime.now(timezone.utc)
rows = []

for day_offset in range(7, -1, -1):
    ts = now - timedelta(days=day_offset, hours=random.uniform(0, 1))

    runtime = random.uniform(55, 130)
    for fv in ["user_features", "product_features"]:
        rows.append((fv, "computation_runtime_seconds", runtime, ts))
        rows.append((fv, "freshness_hours", random.uniform(0.05, 1.2), ts))
        rows.append((fv, "redis_memory_bytes", random.uniform(4_000_000, 11_000_000), ts))

    for col in ["purchase_count_30d", "total_spend_30d", "avg_order_value_30d"]:
        rows.append(("user_features", f"null_rate_{col}", random.uniform(0.0, 0.005), ts))

cur.executemany(
    "INSERT INTO feature_metrics(feature_view, metric_name, metric_value, recorded_at)"
    " VALUES (%s, %s, %s, %s)",
    rows,
)
conn.commit()
cur.close()
conn.close()
print(f"Seeded {len(rows)} rows into feature_metrics.")
