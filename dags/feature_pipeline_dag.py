"""Daily Airflow DAG: compute features → materialize → validate → freshness → email."""
import os
import shutil
import subprocess
from datetime import date, datetime, timedelta, timezone

import psycopg2
from airflow import DAG
from airflow.operators.email import EmailOperator
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

ALERT_EMAIL = os.getenv("ALERT_EMAIL", "admin@example.com")

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
    "email_on_failure": True,
    "email": [ALERT_EMAIL],
}


def compute_features(**ctx):
    """Runs PySpark feature engineering then patches Parquet timestamps to UTC."""
    result = subprocess.run(
        ["/opt/spark/bin/spark-submit", "/opt/feature_engineering/feature_engineering.py"],
        capture_output=True,
        text=True,
        env={**os.environ, "SPARK_HOME": "/opt/spark", "POSTGRES_HOST": "postgres"},
    )
    if result.returncode != 0:
        raise RuntimeError(f"Spark job failed:\n{result.stderr[-3000:]}")

    import pandas as pd

    base = "/opt/data/features"
    for fv in ["user_features", "product_features"]:
        src = os.path.join(base, fv)
        tmp = src + "_tmp"
        df = pd.read_parquet(src)
        ts = pd.to_datetime(df["event_timestamp"])
        df["event_timestamp"] = ts.dt.tz_convert("UTC") if ts.dt.tz is not None else ts.dt.tz_localize("UTC")
        os.makedirs(tmp, exist_ok=True)
        df.to_parquet(os.path.join(tmp, "part-0.parquet"), index=False)
        shutil.rmtree(src)
        os.rename(tmp, src)

    print(result.stdout[-2000:])


def feast_materialize(**ctx):
    """Materializes today's feature snapshot from Parquet into Redis."""
    start = date.today().isoformat() + "T00:00:00"
    end = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    result = subprocess.run(
        ["feast", "--chdir", "/opt/airflow/feature_repo", "materialize", start, end],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(f"Materialization failed:\n{result.stderr}")
    print(result.stdout)


def run_ge_validation(**ctx):
    """Validates feature data quality using Great Expectations."""
    import great_expectations as gx
    import pandas as pd

    context = gx.get_context(mode="ephemeral")
    datasource = context.sources.add_pandas("feature_store_ds")

    feature_path = "/opt/data/features/user_features"
    if not os.path.exists(feature_path):
        raise FileNotFoundError(f"Feature path not found: {feature_path}")

    df = pd.read_parquet(feature_path)
    asset = datasource.add_dataframe_asset("user_features_asset")
    batch_request = asset.build_batch_request(dataframe=df)

    suite = context.add_expectation_suite("user_features_suite")
    validator = context.get_validator(
        batch_request=batch_request,
        expectation_suite_name="user_features_suite",
    )

    validator.expect_column_values_to_not_be_null("purchase_count_30d", mostly=0.98)
    validator.expect_column_mean_to_be_between("total_spend_30d", min_value=0, max_value=10_000_000)
    validator.expect_column_values_to_be_between("days_since_purchase", min_value=0, max_value=365)
    validator.expect_column_values_to_be_between("purchase_count_30d", min_value=0, max_value=10_000)

    results = validator.validate()
    if not results["success"]:
        failed = [
            r["expectation_config"]["expectation_type"]
            for r in results["results"]
            if not r["success"]
        ]
        raise ValueError(f"GE validation FAILED — {failed}")

    try:
        conn = psycopg2.connect("postgresql://feast:feast123@postgres:5432/featurestore")
        cur = conn.cursor()
        for col in ["purchase_count_30d", "total_spend_30d", "avg_order_value_30d"]:
            null_rate = df[col].isnull().mean() if col in df.columns else 0.0
            cur.execute(
                "INSERT INTO feature_metrics(feature_view, metric_name, metric_value)"
                " VALUES (%s, %s, %s)",
                ("user_features", f"null_rate_{col}", float(null_rate)),
            )
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        print(f"Warning: metrics write failed: {e}")

    print("GE validation passed.")


def check_freshness(**ctx):
    """Reads last materialization time from Feast registry and writes freshness metric."""
    import sys
    sys.path.insert(0, "/opt/airflow")
    from feast import FeatureStore

    store = FeatureStore(repo_path="/opt/airflow/feature_repo")
    now = datetime.now(timezone.utc)
    stale = []

    try:
        conn = psycopg2.connect("postgresql://feast:feast123@postgres:5432/featurestore")
        cur = conn.cursor()
    except Exception as e:
        print(f"Warning: cannot connect to PostgreSQL for metrics: {e}")
        conn = cur = None

    for fv_name in ["user_features", "product_features"]:
        try:
            fv = store.get_feature_view(fv_name)
            intervals = fv.materialization_intervals
            if intervals:
                last_ts = intervals[-1][1]
                if last_ts.tzinfo is None:
                    last_ts = last_ts.replace(tzinfo=timezone.utc)
                age_h = (now - last_ts).total_seconds() / 3600
            else:
                age_h = 9999.0
        except Exception:
            age_h = 9999.0

        status = "FRESH" if age_h < 25 else "STALE"
        print(f"[{status}] {fv_name}: {age_h:.1f}h since last materialization")
        if age_h >= 25:
            stale.append(f"{fv_name} ({age_h:.1f}h stale)")

        if cur:
            try:
                cur.execute(
                    "INSERT INTO feature_metrics(feature_view, metric_name, metric_value)"
                    " VALUES (%s,%s,%s)",
                    (fv_name, "freshness_hours", min(age_h, 9999.0)),
                )
            except Exception:
                pass

    if conn:
        conn.commit()
        cur.close()
        conn.close()

    if stale:
        raise ValueError(f"Stale FeatureViews: {stale}")
    print("All FeatureViews are fresh.")


with DAG(
    dag_id="feature_store_daily",
    schedule_interval="0 3 * * *",
    start_date=days_ago(1),
    default_args=DEFAULT_ARGS,
    catchup=False,
    tags=["feature-store", "ml"],
) as dag:

    t_compute = PythonOperator(
        task_id="compute_features",
        python_callable=compute_features,
    )

    t_materialize = PythonOperator(
        task_id="feast_materialize",
        python_callable=feast_materialize,
    )

    t_validate = PythonOperator(
        task_id="ge_validation",
        python_callable=run_ge_validation,
    )

    t_freshness = PythonOperator(
        task_id="freshness_check",
        python_callable=check_freshness,
    )

    t_notify = EmailOperator(
        task_id="email_notify",
        to=ALERT_EMAIL,
        subject="[Feature Store] Daily pipeline completed ✓",
        html_content="""
        <h3>Feature Store Daily Pipeline — SUCCESS</h3>
        <p>Run date: {{ ds }}</p>
        <ul>
          <li>Features computed via PySpark and materialized to Redis</li>
          <li>Great Expectations validation passed</li>
          <li>All FeatureViews are fresh</li>
        </ul>
        """,
    )

    t_compute >> t_materialize >> t_validate >> t_freshness >> t_notify
