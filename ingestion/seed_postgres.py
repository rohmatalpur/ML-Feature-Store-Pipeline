"""Populates PostgreSQL with 10k users, 5k products, and 500k transactions."""
import random
import uuid

import psycopg2
from dotenv import load_dotenv
from faker import Faker

load_dotenv()

fake = Faker()
Faker.seed(42)
random.seed(42)

CONN_STR = "postgresql://feast:feast123@localhost:5432/featurestore"
TIERS = ["bronze", "silver", "gold", "platinum"]
CATEGORIES = ["electronics", "clothing", "groceries", "books", "beauty"]
CHANNELS = ["web", "mobile", "in-store"]
AGE_GROUPS = ["18-24", "25-34", "35-44", "45-54", "55+"]

BATCH = 5_000


def seed():
    conn = psycopg2.connect(CONN_STR)
    cur = conn.cursor()

    print("Seeding users...")
    user_ids = [str(uuid.uuid4()) for _ in range(10_000)]
    for i in range(0, len(user_ids), BATCH):
        batch = user_ids[i : i + BATCH]
        cur.executemany(
            "INSERT INTO users VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
            [
                (
                    uid,
                    random.choice(AGE_GROUPS),
                    random.randint(1, 1825),
                    random.choice(TIERS),
                    fake.country()[:50],
                    fake.date_time_between("-5y", "-1y"),
                )
                for uid in batch
            ],
        )
    conn.commit()

    print("Seeding products...")
    product_ids = [str(uuid.uuid4()) for _ in range(5_000)]
    for i in range(0, len(product_ids), BATCH):
        batch = product_ids[i : i + BATCH]
        cur.executemany(
            "INSERT INTO products VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
            [
                (
                    pid,
                    random.choice(CATEGORIES),
                    round(random.uniform(100, 50_000), 2),
                    round(random.uniform(1.0, 5.0), 1),
                    fake.company(),
                )
                for pid in batch
            ],
        )
    conn.commit()

    print("Seeding transactions (500k rows — takes ~2 minutes)...")
    for start in range(0, 500_000, BATCH):
        cur.executemany(
            "INSERT INTO transactions VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
            [
                (
                    str(uuid.uuid4()),
                    random.choice(user_ids),
                    random.choice(product_ids),
                    round(random.uniform(50, 100_000), 2),
                    random.choice(CHANNELS),
                    fake.date_time_between("-90d", "now"),
                )
                for _ in range(BATCH)
            ],
        )
        conn.commit()
        print(f"  {start + BATCH:,} / 500,000")

    cur.close()
    conn.close()
    print("Done: 10k users, 5k products, 500k transactions")


if __name__ == "__main__":
    seed()
