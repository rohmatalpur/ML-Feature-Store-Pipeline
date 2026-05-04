"""Kafka consumer: micro-batches activity events to MinIO as Parquet every 5 minutes."""
import json
import os
import time
from datetime import datetime, timezone
from io import BytesIO

import boto3
import pandas as pd
from botocore.client import Config
from kafka import KafkaConsumer
from dotenv import load_dotenv

load_dotenv()

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "user_activity"
FLUSH_INTERVAL_S = 300  # 5 minutes
BUCKET = "feature-store-offline"

s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
    aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
    aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
    config=Config(signature_version="s3v4"),
    region_name="us-east-1",
)

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    auto_offset_reset="latest",
    group_id="stream-ingest-group",
)


def flush_to_minio(records: list[dict]) -> None:
    if not records:
        return
    df = pd.DataFrame(records)
    buf = BytesIO()
    df.to_parquet(buf, index=False)
    buf.seek(0)
    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    key = f"raw/activity_events/{ts}.parquet"
    s3.put_object(Bucket=BUCKET, Key=key, Body=buf.read())
    print(f"Flushed {len(records):,} events → s3://{BUCKET}/{key}")


buffer: list[dict] = []
last_flush = time.time()

print(f"Consuming from '{TOPIC}' — flushing every {FLUSH_INTERVAL_S}s")
try:
    for msg in consumer:
        buffer.append(msg.value)
        if time.time() - last_flush >= FLUSH_INTERVAL_S:
            flush_to_minio(buffer)
            buffer = []
            last_flush = time.time()
except KeyboardInterrupt:
    flush_to_minio(buffer)
    print("Stream ingest stopped.")
finally:
    consumer.close()
