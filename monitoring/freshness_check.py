"""Checks Redis for stale FeatureViews and writes freshness metrics to PostgreSQL."""
import os
from datetime import datetime, timezone

import psycopg2
import redis
from dotenv import load_dotenv

load_dotenv()

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
STALENESS_THRESHOLD_H = 25

r = redis.Redis(host=REDIS_HOST, port=6379, decode_responses=True)
conn = psycopg2.connect(f"postgresql://feast:feast123@{POSTGRES_HOST}:5432/featurestore")
cur = conn.cursor()

feature_views = ["user_features", "product_features"]
stale = []

for fv in feature_views:
    key = f"feast__feature_store__last_written__{fv}"
    ts_str = r.get(key)

    if ts_str is None:
        print(f"[WARN] {fv}: no materialization timestamp found in Redis")
        age_h = float("inf")
    else:
        ts = datetime.fromisoformat(ts_str)
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        age_h = (datetime.now(timezone.utc) - ts).total_seconds() / 3600
        status = "FRESH" if age_h < STALENESS_THRESHOLD_H else "STALE"
        print(f"[{status}] {fv}: last materialized {age_h:.1f}h ago")
        if age_h >= STALENESS_THRESHOLD_H:
            stale.append(fv)

    cur.execute(
        "INSERT INTO feature_metrics(feature_view, metric_name, metric_value) VALUES (%s,%s,%s)",
        (fv, "freshness_hours", min(age_h, 9999.0)),
    )

    try:
        info = r.info("memory")
        cur.execute(
            "INSERT INTO feature_metrics(feature_view, metric_name, metric_value) VALUES (%s,%s,%s)",
            (fv, "redis_memory_bytes", float(info.get("used_memory", 0))),
        )
    except Exception:
        pass

conn.commit()
cur.close()
conn.close()

if stale:
    print(f"\nSTALE FeatureViews detected: {stale}")
    raise SystemExit(1)

print("\nAll FeatureViews are fresh.")
