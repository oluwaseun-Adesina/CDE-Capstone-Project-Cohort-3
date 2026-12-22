"""Course S3 bucket (App_Events, Driver_gps_pings) -> S3 raw -> Snowflake RAW.

Handles late-arriving partitions through a key + ETag manifest (see extractor).
"""

from __future__ import annotations

from airflow.sdk import dag, task

from cdebite.config import S3_ENTITIES, get_settings
from cdebite.dag_defaults import DEFAULT_ARGS, RAW_S3_EVENTS, START_DATE


@dag(
    dag_id="cdebite_extract_s3_events",
    schedule="@daily",
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["cdebite", "extract", "s3"],
)
def cdebite_extract_s3_events():
    @task
    def extract(entity: str, **context) -> dict:
        from cdebite.extractors.s3_events import extract_entity
        from cdebite.raw_writer import safe_batch_id

        return extract_entity(entity, safe_batch_id(context["run_id"]), get_settings())

    @task
    def load(result: dict) -> dict:
        from cdebite.loaders.snowflake import copy_into_raw

        # No explicit file list: COPY's load history skips files already loaded,
        # and picks up anything a failed earlier run wrote but never loaded.
        return copy_into_raw("s3", result["entity"], get_settings())

    @task(outlets=[RAW_S3_EVENTS])
    def publish(results: list[dict]) -> None:
        print({r["table"]: r["rows_loaded"] for r in results})

    publish(load.expand(result=extract.expand(entity=S3_ENTITIES)))


cdebite_extract_s3_events()
