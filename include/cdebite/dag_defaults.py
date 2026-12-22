"""Shared DAG settings: retries with backoff, failure alerts, assets."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import Asset

from cdebite.alerts import notify_failure

START_DATE = datetime(2026, 12, 1)

DEFAULT_ARGS = {
    "owner": "cdebite-data",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=20),
    "on_failure_callback": notify_failure,
}

# Each extract DAG marks its asset updated once its data is in Snowflake RAW.
# The dbt DAG is scheduled on all three.
RAW_SUPABASE = Asset(name="cdebite_raw_supabase")
RAW_S3_EVENTS = Asset(name="cdebite_raw_s3_events")
RAW_SHEETS = Asset(name="cdebite_raw_sheets")
