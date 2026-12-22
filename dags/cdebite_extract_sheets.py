"""Google Sheets (4 trackers) -> S3 raw -> Snowflake RAW, full refresh."""

from __future__ import annotations

from airflow.sdk import dag, task

from cdebite.config import SHEET_ENTITIES, get_settings
from cdebite.dag_defaults import DEFAULT_ARGS, RAW_SHEETS, START_DATE


@dag(
    dag_id="cdebite_extract_sheets",
    schedule="@daily",
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["cdebite", "extract", "sheets"],
)
def cdebite_extract_sheets():
    @task
    def extract(entity: str, **context) -> dict:
        from cdebite.extractors.sheets import extract_sheet
        from cdebite.raw_writer import safe_batch_id

        return extract_sheet(entity, safe_batch_id(context["run_id"]), get_settings())

    @task
    def load(result: dict) -> dict:
        from cdebite.loaders.snowflake import copy_into_raw

        return copy_into_raw(
            "sheets", result["entity"], get_settings(), only_key=result["key"], full_refresh=True
        )

    @task(outlets=[RAW_SHEETS])
    def publish(results: list[dict]) -> None:
        print({r["table"]: r["rows_loaded"] for r in results})

    publish(load.expand(result=extract.expand(entity=SHEET_ENTITIES)))


cdebite_extract_sheets()
