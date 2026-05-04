"""
Locust load test for the FastAPI serving endpoint.
Run: locust -f tests/test_latency.py --host http://localhost:8000 --users 50 --spawn-rate 5
Target: p50 < 5ms, p99 < 15ms at 50 concurrent users.
"""
import random
import uuid

from locust import HttpUser, between, task


SAMPLE_USER_IDS = [str(uuid.uuid4()) for _ in range(100)]
SAMPLE_PRODUCT_IDS = [str(uuid.uuid4()) for _ in range(100)]


class FeatureStoreUser(HttpUser):
    wait_time = between(0.05, 0.2)

    @task(10)
    def get_features(self):
        payload = {
            "user_id": random.choice(SAMPLE_USER_IDS),
            "product_id": random.choice(SAMPLE_PRODUCT_IDS),
            "txn_amount": round(random.uniform(100, 50_000), 2),
        }
        with self.client.post("/features", json=payload, catch_response=True) as resp:
            if resp.status_code == 200:
                data = resp.json()
                latency = data.get("latency_ms", 0)
                if latency > 50:
                    resp.failure(f"Latency too high: {latency}ms")
                else:
                    resp.success()
            else:
                resp.failure(f"HTTP {resp.status_code}")

    @task(1)
    def health_check(self):
        self.client.get("/health")
