# ML Feature Store Pipeline

A production-grade, dual-store ML feature store built with **Feast**, **PySpark**, **Redis**, and **FastAPI**. Solves the #1 silent killer of production ML systems — **training/serving skew** — by computing features once, storing them in a versioned registry, and making them available both offline (point-in-time correct training) and online (sub-5ms inference).

---

## Why This Project Exists

Most ML systems break in production not because the model is wrong, but because the features used at training time differ from those available at serving time. This problem — **training/serving skew** — is invisible until your model starts degrading in production.

This project eliminates that problem at the infrastructure level:

| Problem | Without a Feature Store | With This System |
|---|---|---|
| **Training/serving skew** | Training and inference pipelines compute features independently → silent divergence | Single PySpark job computes features once; both training and serving read from the same store |
| **Point-in-time leakage** | Training rows accidentally see future feature values → inflated offline AUC | `get_historical_features()` returns the exact value valid *at* each training row's timestamp |
| **Feature reuse** | Every team rewrites `user_purchase_count_30d` differently | Shared Feast registry — define once, consume everywhere |
| **Online latency** | Computing features at inference time adds 100–500ms | Pre-materialized in Redis → sub-5ms retrieval |
| **Staleness** | No visibility into when features were last updated | Airflow monitors freshness; Grafana alerts on stale FeatureViews |

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                        DATA SOURCES                         │
│  ┌──────────────────┐  ┌─────────────┐  ┌───────────────┐  │
│  │  Streaming events │  │ Transactions│  │    Products   │  │
│  │   (Kafka)         │  │(PostgreSQL) │  │    & Users    │  │
│  └────────┬─────────┘  └──────┬──────┘  └───────┬───────┘  │
└───────────┼───────────────────┼─────────────────┼──────────┘
            │                   │                 │
            ▼                   ▼                 ▼
┌─────────────────────────────────────────────────────────────┐
│               PYSPARK FEATURE ENGINEERING                    │
│  30d/7d window aggregations · Entity joins · Type casting   │
│  Output: Feast-compatible Parquet with event_timestamp col  │
└──────────────────────────┬──────────────────────────────────┘
            ┌──────────────┼──────────────┐
            ▼              ▼              ▼
┌──────────────┐  ┌──────────────┐  ┌──────────────────────┐
│ ONLINE STORE │  │   REGISTRY   │  │   OFFLINE STORE      │
│  Redis 7     │  │  PostgreSQL  │  │  Parquet (local/S3)  │
│  <5ms        │  │  + Feast UI  │  │  Training datasets   │
│  serving     │  │  at :8888    │  │  Point-in-time joins │
└──────┬───────┘  └──────────────┘  └──────────┬───────────┘
       │                                        │
       ▼                                        ▼
┌──────────────┐                     ┌──────────────────────┐
│  FastAPI     │                     │  XGBoost Classifier  │
│  /features   │                     │  AUC: 0.6646         │
│  3.66ms p50  │                     │  Point-in-time safe  │
└──────────────┘                     └──────────────────────┘
            │                                   │
            └──────────────┬────────────────────┘
                           ▼
┌─────────────────────────────────────────────────────────────┐
│               AIRFLOW DAILY ORCHESTRATION                    │
│  compute_features → feast_materialize → ge_validation       │
│  → freshness_check → email_notify                           │
└─────────────────────────────────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────┐
│               GRAFANA MONITORING DASHBOARD                   │
│  Computation runtime · Null rates · Redis memory · Freshness│
└─────────────────────────────────────────────────────────────┘
```

---

## Running Services

One command starts the entire stack:

```bash
docker compose up -d --build
```

| Service | URL | Purpose |
|---|---|---|
| Spark Master UI | http://localhost:8080 | Monitor Spark jobs |
| Kafka | localhost:9092 | Streaming event broker |
| Redis | localhost:6379 | Online feature store |
| MinIO Console | http://localhost:9001 | Browse offline Parquet files |
| PostgreSQL | localhost:5432 | Source DB + Feast registry |
| Feast UI | http://localhost:8888 | Feature catalog + lineage |
| FastAPI docs | http://localhost:8000/docs | Interactive serving API |
| Airflow UI | http://localhost:8082 | Pipeline orchestration |
| Grafana | http://localhost:3000 | Feature health dashboard |
| Jupyter Lab | http://localhost:8889 | EDA + model evaluation notebooks |

---

## Tech Stack

| Layer | Technology | Role |
|---|---|---|
| Feature store | Feast 0.40 | Registry, materialization, point-in-time joins |
| Feature computation | PySpark 3.5 | 30d/7d window aggregations over 90-day transaction history |
| Online store | Redis 7 | Sub-5ms feature retrieval for inference |
| Offline store | Parquet (local/MinIO) | Training dataset generation |
| Feature registry | PostgreSQL 15 | Feast metadata, lineage, versioning |
| Serving API | FastAPI + Uvicorn | HTTP endpoint consumed by inference services |
| ML model | XGBoost 2.0 | Purchase probability classifier |
| Orchestration | Apache Airflow 2.9 | Daily pipeline with retry logic and email alerts |
| Data quality | Great Expectations 0.18 | Null rate and distribution drift detection |
| Monitoring | Grafana 10 | Feature health dashboard backed by PostgreSQL |
| Streaming | Apache Kafka 7.5 | Real-time event ingestion |
| Containerisation | Docker Compose | Fully reproducible 10-service stack |

---

## Feature Catalog

### User Features (keyed by `user_id`)


### Product Features (keyed by `product_id`)


### On-Demand Feature (computed at request time)

| Feature | Description |
|---|---|
| `amount_vs_avg_ratio` | Current transaction amount ÷ user's historical average — captures whether this purchase is unusually large or small |

---

## Quick Start — Synthetic Data (Recommended)

### Setup

```bash
# 1. Clone the repo
git clone <your-repo-url>
cd ml-feature-store

# 2. Create virtual environment
py -3.11 -m venv venv
venv\Scripts\activate        # Windows
source venv/bin/activate      # macOS/Linux

# 3. Install local dependencies
pip install -r requirements.txt

# 4. Copy environment file and fill in email credentials
cp .env.example .env
# Edit .env: set SMTP_USER, SMTP_PASSWORD (Gmail App Password), ALERT_EMAIL

# 5. Start all Docker services
docker compose up -d --build

# 6. Wait ~60 seconds for services to initialise, then seed the database
python ingestion/seed_postgres.py

# 7. Set up MinIO bucket
python infra/setup_minio.py

# 8. Register Feast feature definitions
cd feature_repo
feast apply
cd ..

# 9. Run PySpark feature engineering (inside Spark container)
docker compose exec -u root spark-master pip install pandas psycopg2-binary python-dotenv -q
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/feature_engineering/feature_engineering.py

# 10. Push features to Redis
cd feature_repo
feast materialize 2026-01-01T00:00:00 $(python -c "from datetime import datetime,timezone; print(datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S'))")
cd ..

# 11. Train the XGBoost model
python training/train.py

# 12. Start the serving API
uvicorn serving.main:app --host 0.0.0.0 --port 8000 --reload
```


---

## Using Your Own Data

The pipeline is designed to work with any e-commerce transaction dataset. You need three tables — **users**, **products**, and **transactions** — in PostgreSQL.

### Schema Requirements

```sql
-- Minimum required schema
CREATE TABLE users (
    user_id    VARCHAR(36) PRIMARY KEY,   -- any unique identifier
    -- any additional columns are fine (ignored by feature engineering)
    created_at TIMESTAMP NOT NULL
);

CREATE TABLE products (
    product_id VARCHAR(36) PRIMARY KEY,
    category   VARCHAR(50) NOT NULL,      -- used for unique_categories_30d feature
    list_price DECIMAL(10,2) NOT NULL
);

CREATE TABLE transactions (
    txn_id     VARCHAR(36) PRIMARY KEY,
    user_id    VARCHAR(36) NOT NULL REFERENCES users(user_id),
    product_id VARCHAR(36) NOT NULL REFERENCES products(product_id),
    amount     DECIMAL(10,2) NOT NULL,    -- transaction value
    timestamp  TIMESTAMP NOT NULL         -- when the transaction occurred
);
```

### Loading Your Data

**Option A — CSV files:**

```python
import pandas as pd
import psycopg2
from sqlalchemy import create_engine

engine = create_engine("postgresql://feast:feast123@localhost:5432/featurestore")

# Load your CSVs
users_df    = pd.read_csv("your_users.csv")
products_df = pd.read_csv("your_products.csv")
txns_df     = pd.read_csv("your_transactions.csv")

# Ensure required columns exist and push to PostgreSQL
users_df.to_sql("users",        engine, if_exists="replace", index=False)
products_df.to_sql("products",  engine, if_exists="replace", index=False)
txns_df.to_sql("transactions",  engine, if_exists="replace", index=False)
```

**Option B — Kaggle datasets (recommended for realistic signal):**

| Dataset | Rows | Notes |
|---|---|---|
| [Brazilian E-Commerce (Olist)](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) | 100k orders | Rich user/product/review data |
| [Instacart Market Basket](https://www.kaggle.com/datasets/psparks/instacart-market-basket-analysis) | 3M orders | Reorder behaviour, departments |

After loading, run from Step 9 in the Quick Start above — the rest of the pipeline is identical.

### Adapting Feature Engineering

If your column names differ, edit `feature_engineering/feature_engineering.py`:

```python
# Change these to match your column names
txns_pd = pd.read_sql("""
    SELECT
        t.txn_id,          -- rename to match your PK
        t.user_id,
        t.product_id,
        t.amount,          -- the transaction value column
        t.channel,
        t.timestamp,       -- when the transaction happened
        p.category
    FROM transactions t
    JOIN products p USING (product_id)
    WHERE t.timestamp >= NOW() - INTERVAL '90 days'
""", conn)
```

---


## Airflow DAG

Access the Airflow UI at http://localhost:8082 (admin/admin).

1. Find the `feature_store_daily` DAG
2. Toggle it **on** (unpause)
3. Click ▶ to trigger a manual run

The pipeline completes in approximately 5–6 minutes. Monitor task logs directly:

```bash
docker compose logs airflow-scheduler --tail=100
```

---

## Model Performance

| Metric | Value |
|---|---|
| Algorithm | XGBoost (gradient boosted trees) |
| Training rows | 40,000 |
| Test rows | 10,000 |
| Test AUC | 0.6646 |
| Features | 10 (7 user + 3 product) |
| Training method | Point-in-time correct via Feast |

The AUC of 0.6646 is expected for synthetic random data — real e-commerce data with genuine purchase patterns typically achieves 0.80–0.88 AUC with this feature set.

---


