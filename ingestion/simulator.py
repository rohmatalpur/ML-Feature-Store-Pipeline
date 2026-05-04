"""Kafka producer: emits realistic user activity events at ~10 events/second."""
import json
import random
import time
import uuid
from datetime import datetime, timezone

import psycopg2
from kafka import KafkaProducer
from dotenv import load_dotenv

load_dotenv()

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "user_activity"
EVENT_TYPES = ["view", "add_to_cart", "purchase", "search", "wishlist"]

conn = psycopg2.connect("postgresql://feast:feast123@localhost:5432/featurestore")
cur = conn.cursor()
cur.execute("SELECT user_id FROM users LIMIT 2000")
user_ids = [r[0] for r in cur.fetchall()]
cur.execute("SELECT product_id, category FROM products LIMIT 2000")
products = cur.fetchall()
cur.close()
conn.close()

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print(f"Streaming events to Kafka topic '{TOPIC}' — Ctrl+C to stop")
try:
    while True:
        product_id, category = random.choice(products)
        event = {
            "event_id": str(uuid.uuid4()),
            "user_id": random.choice(user_ids),
            "product_id": product_id,
            "category": category,
            "event_type": random.choice(EVENT_TYPES),
            "session_duration_s": random.randint(5, 600),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        producer.send(TOPIC, value=event)
        time.sleep(0.1)
except KeyboardInterrupt:
    print("Simulator stopped.")
finally:
    producer.close()
