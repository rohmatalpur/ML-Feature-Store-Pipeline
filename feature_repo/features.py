from datetime import timedelta

import pandas as pd
from feast import Entity, FeatureView, Field, FileSource, RequestSource
from feast.on_demand_feature_view import on_demand_feature_view
from feast.types import Float32, Int64

import os as _os
_REPO_DIR = _os.path.dirname(_os.path.abspath(__file__))
_DEFAULT_FEATURES_DIR = _os.path.join(_REPO_DIR, "..", "data", "features")
_FEATURES_DIR = _os.getenv("FEATURE_DATA_PATH", _DEFAULT_FEATURES_DIR)

user = Entity(name="user_id", join_keys=["user_id"])
product = Entity(name="product_id", join_keys=["product_id"])

user_source = FileSource(
    path=_os.path.join(_FEATURES_DIR, "user_features"),
    timestamp_field="event_timestamp",
)

product_source = FileSource(
    path=_os.path.join(_FEATURES_DIR, "product_features"),
    timestamp_field="event_timestamp",
)

user_fv = FeatureView(
    name="user_features",
    entities=[user],
    ttl=timedelta(days=7),
    schema=[
        Field(name="purchase_count_30d",    dtype=Int64),
        Field(name="total_spend_30d",        dtype=Float32),
        Field(name="avg_order_value_30d",    dtype=Float32),
        Field(name="purchase_count_7d",      dtype=Int64),
        Field(name="total_spend_7d",         dtype=Float32),
        Field(name="days_since_purchase",    dtype=Int64),
        Field(name="unique_categories_30d",  dtype=Int64),
    ],
    source=user_source,
)

product_fv = FeatureView(
    name="product_features",
    entities=[product],
    ttl=timedelta(days=1),
    schema=[
        Field(name="purchase_count_30d",  dtype=Int64),
        Field(name="avg_sale_price",      dtype=Float32),
        Field(name="price_stddev",        dtype=Float32),
        Field(name="unique_buyers_30d",   dtype=Int64),
    ],
    source=product_source,
)

# Note: on_demand_feature_view omitted from registry due to dill/Python 3.11
# incompatibility with feast ui. The amount_vs_avg_ratio feature is computed
# directly in serving/main.py at request time.
