"""
Creates and saves a Great Expectations expectation suite for user_features.
Run once to initialize: python ge/suites/user_features_suite.py
"""
import os
import pandas as pd
import great_expectations as gx

BASE = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(__file__))), "data", "features", "user_features")

context = gx.get_context(context_root_dir=os.path.dirname(os.path.dirname(__file__)))

datasource = context.sources.add_or_update_pandas(name="feature_store_ds")
asset = datasource.add_or_update_parquet_asset(name="user_features_asset", path=BASE)

suite_name = "user_features_suite"
try:
    suite = context.get_expectation_suite(suite_name)
except Exception:
    suite = context.add_expectation_suite(suite_name)

batch_request = asset.build_batch_request()
validator = context.get_validator(
    batch_request=batch_request,
    expectation_suite_name=suite_name,
)

validator.expect_column_to_exist("purchase_count_30d")
validator.expect_column_to_exist("total_spend_30d")
validator.expect_column_to_exist("avg_order_value_30d")
validator.expect_column_to_exist("event_timestamp")
validator.expect_column_values_to_not_be_null("purchase_count_30d", mostly=0.98)
validator.expect_column_values_to_not_be_null("total_spend_30d", mostly=0.98)
validator.expect_column_values_to_be_between("purchase_count_30d", min_value=0, max_value=10_000)
validator.expect_column_values_to_be_between("days_since_purchase", min_value=0, max_value=365)
validator.expect_column_values_to_be_between("avg_order_value_30d", min_value=0)
validator.expect_column_mean_to_be_between("total_spend_30d", min_value=100, max_value=10_000_000)

validator.save_expectation_suite(discard_failed_expectations=False)
print(f"Saved expectation suite: {suite_name}")
