"""Unit and integration tests for feature store components."""
import os
import sys
import pytest
import pandas as pd
from datetime import datetime, timezone, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

FEATURE_PATH = os.path.join(os.path.dirname(os.path.dirname(__file__)), "data", "features")


class TestFeatureSchema:
    """Validates Parquet output schema and data quality."""

    @pytest.fixture(scope="class")
    def user_df(self):
        path = os.path.join(FEATURE_PATH, "user_features")
        if not os.path.exists(path):
            pytest.skip("Run feature_engineering.py first")
        return pd.read_parquet(path)

    @pytest.fixture(scope="class")
    def product_df(self):
        path = os.path.join(FEATURE_PATH, "product_features")
        if not os.path.exists(path):
            pytest.skip("Run feature_engineering.py first")
        return pd.read_parquet(path)

    def test_user_features_columns(self, user_df):
        required = {
            "user_id", "purchase_count_30d", "total_spend_30d",
            "avg_order_value_30d", "purchase_count_7d", "total_spend_7d",
            "days_since_purchase", "unique_categories_30d", "event_timestamp",
        }
        assert required.issubset(set(user_df.columns)), \
            f"Missing columns: {required - set(user_df.columns)}"

    def test_product_features_columns(self, product_df):
        required = {
            "product_id", "purchase_count_30d", "avg_sale_price",
            "price_stddev", "unique_buyers_30d", "event_timestamp",
        }
        assert required.issubset(set(product_df.columns))

    def test_user_features_no_negative_counts(self, user_df):
        assert (user_df["purchase_count_30d"] >= 0).all()
        assert (user_df["purchase_count_7d"] >= 0).all()

    def test_user_features_null_rate(self, user_df):
        null_rate = user_df["purchase_count_30d"].isnull().mean()
        assert null_rate < 0.02, f"Null rate too high: {null_rate:.2%}"

    def test_user_features_positive_spend(self, user_df):
        non_null = user_df["total_spend_30d"].dropna()
        assert (non_null >= 0).all()

    def test_days_since_purchase_range(self, user_df):
        valid = user_df["days_since_purchase"].dropna()
        assert (valid >= 0).all()
        assert (valid <= 365).all()

    def test_event_timestamp_recent(self, user_df):
        max_ts = pd.to_datetime(user_df["event_timestamp"]).max()
        if max_ts.tzinfo is None:
            max_ts = max_ts.tz_localize("UTC")
        age = datetime.now(timezone.utc) - max_ts
        assert age < timedelta(days=2), f"event_timestamp is {age.days} days old"

    def test_product_features_positive_price(self, product_df):
        assert (product_df["avg_sale_price"].dropna() > 0).all()

    def test_no_duplicate_user_ids(self, user_df):
        assert not user_df["user_id"].duplicated().any()

    def test_no_duplicate_product_ids(self, product_df):
        assert not product_df["product_id"].duplicated().any()


class TestFeastRegistry:
    """Validates Feast feature definitions are registered correctly."""

    @pytest.fixture(scope="class")
    def store(self):
        try:
            from feast import FeatureStore
            repo = os.path.join(os.path.dirname(os.path.dirname(__file__)), "feature_repo")
            return FeatureStore(repo_path=repo)
        except Exception:
            pytest.skip("Feast registry not accessible")

    def test_feature_views_registered(self, store):
        views = {fv.name for fv in store.list_feature_views()}
        assert "user_features" in views
        assert "product_features" in views

    def test_entities_registered(self, store):
        entities = {e.name for e in store.list_entities()}
        assert "user_id" in entities
        assert "product_id" in entities

    def test_user_features_count(self, store):
        fv = store.get_feature_view("user_features")
        assert len(fv.features) == 7

    def test_product_features_count(self, store):
        fv = store.get_feature_view("product_features")
        assert len(fv.features) == 4
