"""Supabase Postgres -> S3 raw (Parquet) -> Snowflake RAW, incremental.

No catchup needed: extraction follows a stored watermark, not the run's date,
so if the PC was off the next run picks up everything since the last success.
"""

from __future__ import annotations

from airflow.sdk import dag, task

from cdebite.config import SUPABASE_TABLES, get_settings
from cdebite.dag_defaults import DEFAULT_ARGS, RAW_SUPABASE, START_DATE


@dag(
    dag_id="cdebite_extract_supabase",
    schedule="@daily",
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["cdebite", "extract", "supabase"],
)
def cdebite_extract_supabase():
    @task(max_active_tis_per_dagrun=3)
    def extract(entity: str, **context) -> dict:
        from cdebite.extractors.supabase import extract_table
        from cdebite.raw_writer import safe_batch_id

        return extract_table(entity, safe_batch_id(context["run_id"]), get_settings())

    @task
    def load(result: dict) -> dict:
        from cdebite.loaders.snowflake import copy_into_raw

        # No explicit file list: load history skips loaded files and also picks
        # up a file whose load failed on an earlier run.
        return copy_into_raw("supabase", result["entity"], get_settings())

    @task(outlets=[RAW_SUPABASE])
    def publish(results: list[dict]) -> None:
        print({r["table"]: r["rows_loaded"] for r in results})

    loaded = load.expand(result=extract.expand(entity=list(SUPABASE_TABLES)))
    publish(loaded)


cdebite_extract_supabase()
