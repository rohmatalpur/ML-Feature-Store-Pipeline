import os
import time

from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from feast import FeatureStore
from pydantic import BaseModel

load_dotenv()

app = FastAPI(title="Feature Store Serving API", version="1.0")

REPO_PATH = os.path.join(os.path.dirname(os.path.dirname(__file__)), "feature_repo")
store = FeatureStore(repo_path=REPO_PATH)

FEATURE_REFS = [
    "user_features:purchase_count_30d",
    "user_features:total_spend_30d",
    "user_features:avg_order_value_30d",
    "user_features:purchase_count_7d",
    "user_features:days_since_purchase",
    "user_features:unique_categories_30d",
    "product_features:purchase_count_30d",
    "product_features:avg_sale_price",
    "product_features:unique_buyers_30d",
]


class FeaturesRequest(BaseModel):
    user_id: str
    product_id: str
    txn_amount: float | None = None


class FeaturesResponse(BaseModel):
    features: dict
    latency_ms: float
    missing_features: list[str]


@app.post("/features", response_model=FeaturesResponse)
def get_features(req: FeaturesRequest):
    t0 = time.perf_counter()
    try:
        result = store.get_online_features(
            features=FEATURE_REFS,
            entity_rows=[{"user_id": req.user_id, "product_id": req.product_id}],
            full_feature_names=True,
        ).to_dict()
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

    features = {
        k: v[0] for k, v in result.items() if k not in ("user_id", "product_id")
    }
    missing = [k for k, v in features.items() if v is None]

    if req.txn_amount is not None and features.get("avg_order_value_30d"):
        features["amount_vs_avg_ratio"] = round(
            req.txn_amount / max(features["avg_order_value_30d"], 1.0), 4
        )

    return FeaturesResponse(
        features=features,
        latency_ms=round((time.perf_counter() - t0) * 1000, 2),
        missing_features=missing,
    )


@app.get("/health")
def health():
    try:
        store.get_online_features(
            features=["user_features:purchase_count_30d"],
            entity_rows=[{"user_id": "health-check"}],
            full_feature_names=True,
        )
        redis_status = "connected"
    except Exception:
        redis_status = "unavailable"
    return {"status": "ok", "redis": redis_status}
