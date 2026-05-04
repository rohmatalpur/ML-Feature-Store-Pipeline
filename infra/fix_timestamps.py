"""Patches event_timestamp in feature Parquet files from tz-naive to UTC-aware."""
import os
import shutil
import pandas as pd

BASE = os.path.join(os.path.dirname(os.path.dirname(__file__)), "data", "features")

for fv in ["user_features", "product_features"]:
    src = os.path.join(BASE, fv)
    tmp = src + "_tmp"

    df = pd.read_parquet(src)
    before = str(df["event_timestamp"].dtype)
    df["event_timestamp"] = pd.to_datetime(df["event_timestamp"]).dt.tz_localize("UTC")

    os.makedirs(tmp, exist_ok=True)
    df.to_parquet(os.path.join(tmp, "part-0.parquet"), index=False)

    shutil.rmtree(src)
    os.rename(tmp, src)
    print(f"{fv}: {before} → {df['event_timestamp'].dtype}  ({len(df):,} rows)")

print("Done. Re-run: python training/train.py")
