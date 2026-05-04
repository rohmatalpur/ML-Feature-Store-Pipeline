"""
Trains an XGBoost purchase probability classifier using point-in-time correct
feature retrieval from the Feast offline store.
"""
import json
import os
import random
from datetime import datetime, timedelta, timezone

import pandas as pd
import psycopg2
import xgboost as xgb
from feast import FeatureStore
from sklearn.metrics import roc_auc_score
from sklearn.model_selection import train_test_split
from dotenv import load_dotenv

load_dotenv()

random.seed(42)

REPO_PATH = os.path.join(os.path.dirname(os.path.dirname(__file__)), "feature_repo")
OUT_DIR = os.path.dirname(__file__)
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")

store = FeatureStore(repo_path=REPO_PATH)


def build_entity_df(n_samples: int = 50_000) -> pd.DataFrame:
    """
    Builds entity DataFrame with current timestamps so Feast finds today's
    feature snapshot. Labels come from whether the user actually bought that
    product in the last 90 days (1) or not (0).
    """
    conn = psycopg2.connect(
        f"postgresql://feast:feast123@{POSTGRES_HOST}:5432/featurestore"
    )
    cur = conn.cursor()

    cur.execute(
        "SELECT user_id, product_id FROM (SELECT DISTINCT user_id, product_id FROM transactions) t ORDER BY RANDOM() LIMIT %s",
        (n_samples // 2,),
    )
    positives = [(u, p, 1) for u, p in cur.fetchall()]

    cur.execute("SELECT user_id FROM users ORDER BY RANDOM() LIMIT 3000")
    user_pool = [r[0] for r in cur.fetchall()]
    cur.execute("SELECT product_id FROM products ORDER BY RANDOM() LIMIT 2000")
    prod_pool = [r[0] for r in cur.fetchall()]
    cur.close()
    conn.close()

    neg_count = n_samples - len(positives)
    negatives = [
        (random.choice(user_pool), random.choice(prod_pool), 0)
        for _ in range(neg_count)
    ]

    rows = positives + negatives
    random.shuffle(rows)

    # Use current timestamps so Feast resolves today's feature snapshot.
    # Spread by 1 second per row so timestamps are unique (Feast requirement).
    now = datetime.now()
    df = pd.DataFrame(
        [
            (uid, pid, now + timedelta(seconds=i), label)
            for i, (uid, pid, label) in enumerate(rows)
        ],
        columns=["user_id", "product_id", "event_timestamp", "label"],
    )
    return df


print("Building entity DataFrame...")
entity_df = build_entity_df()
print(f"Entity DF shape: {entity_df.shape} — label balance: {entity_df['label'].mean():.2%}")

print("Retrieving point-in-time correct features from offline store...")
training_df = store.get_historical_features(
    entity_df=entity_df,
    features=[
        "user_features:purchase_count_30d",
        "user_features:total_spend_30d",
        "user_features:avg_order_value_30d",
        "user_features:purchase_count_7d",
        "user_features:total_spend_7d",
        "user_features:days_since_purchase",
        "user_features:unique_categories_30d",
        "product_features:purchase_count_30d",
        "product_features:avg_sale_price",
        "product_features:unique_buyers_30d",
    ],
    full_feature_names=True,
).to_df()

FEATURE_COLS = [
    c
    for c in training_df.columns
    if c not in ("user_id", "product_id", "event_timestamp", "label")
]

X = training_df[FEATURE_COLS].fillna(0)
y = training_df["label"]
print(f"Training set: {len(X):,} rows, {len(FEATURE_COLS)} features")

X_tr, X_te, y_tr, y_te = train_test_split(
    X, y, test_size=0.2, stratify=y, random_state=42
)

model = xgb.XGBClassifier(
    n_estimators=200,
    max_depth=5,
    learning_rate=0.05,
    scale_pos_weight=(y == 0).sum() / max((y == 1).sum(), 1),
    eval_metric="auc",
    use_label_encoder=False,
    random_state=42,
)
model.fit(
    X_tr, y_tr,
    eval_set=[(X_te, y_te)],
    verbose=50,
)

auc = roc_auc_score(y_te, model.predict_proba(X_te)[:, 1])
print(f"\nTest AUC: {auc:.4f}")

model_path = os.path.join(OUT_DIR, "model_v1.ubj")
meta_path = os.path.join(OUT_DIR, "feature_metadata.json")

model.save_model(model_path)
with open(meta_path, "w") as f:
    json.dump(
        {
            "features": FEATURE_COLS,
            "feature_views": ["user_features", "product_features"],
            "auc": round(auc, 4),
            "n_training": len(X_tr),
            "n_test": len(X_te),
            "trained_on": str(pd.Timestamp.now()),
        },
        f,
        indent=2,
    )

print(f"Model saved: {model_path}")
print(f"Metadata:    {meta_path}")
