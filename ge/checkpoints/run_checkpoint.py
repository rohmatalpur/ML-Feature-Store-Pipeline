"""Runs GE validation checkpoint against the latest user_features Parquet."""
import os
import sys
import pandas as pd
import great_expectations as gx

GE_DIR = os.path.dirname(os.path.dirname(__file__))
FEATURE_PATH = os.path.join(
    os.path.dirname(os.path.dirname(GE_DIR)), "data", "features", "user_features"
)

context = gx.get_context(context_root_dir=GE_DIR)

datasource = context.sources.add_or_update_pandas(name="feature_store_ds")
asset = datasource.add_or_update_parquet_asset(name="user_features_asset", path=FEATURE_PATH)
batch_request = asset.build_batch_request()

validator = context.get_validator(
    batch_request=batch_request,
    expectation_suite_name="user_features_suite",
)

results = validator.validate()
if not results["success"]:
    failed = [r["expectation_config"]["expectation_type"] for r in results["results"] if not r["success"]]
    print(f"FAILED: {failed}", file=sys.stderr)
    sys.exit(1)

print("All expectations passed.")
