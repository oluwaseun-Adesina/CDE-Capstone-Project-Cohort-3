"""dbt staging -> intermediate -> marts, rendered as one Airflow task per model
(plus its tests) by astronomer-cosmos. Runs when all three raw assets update.

dbt lives in its own virtualenv inside the image (its dependencies conflict
with Airflow's). The DAG parses from target/manifest.json when it exists, which
keeps DAG parsing fast; run `make dbt-parse` after changing models.
"""

from __future__ import annotations

import os
from pathlib import Path

from cosmos import DbtDag, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import LoadMode, TestBehavior

from cdebite.dag_defaults import DEFAULT_ARGS, RAW_S3_EVENTS, RAW_SHEETS, RAW_SUPABASE, START_DATE

DBT_PROJECT = Path(os.getenv("DBT_PROJECT_DIR", "/opt/airflow/dbt/cdebite"))
DBT_EXECUTABLE = os.getenv("DBT_EXECUTABLE", "/home/airflow/dbt_venv/bin/dbt")
MANIFEST = DBT_PROJECT / "target" / "manifest.json"

cdebite_transform_dbt = DbtDag(
    dag_id="cdebite_transform_dbt",
    schedule=[RAW_SUPABASE, RAW_S3_EVENTS, RAW_SHEETS],
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["cdebite", "transform", "dbt"],
    project_config=ProjectConfig(
        dbt_project_path=DBT_PROJECT,
        manifest_path=MANIFEST if MANIFEST.exists() else None,
        install_dbt_deps=True,
    ),
    profile_config=ProfileConfig(
        profile_name="cdebite",
        target_name=os.getenv("DBT_TARGET", "prod"),
        profiles_yml_filepath=DBT_PROJECT / "profiles.yml",
    ),
    execution_config=ExecutionConfig(dbt_executable_path=DBT_EXECUTABLE),
    render_config=RenderConfig(
        load_method=LoadMode.DBT_MANIFEST if MANIFEST.exists() else LoadMode.AUTOMATIC,
        test_behavior=TestBehavior.AFTER_EACH,  # a failing test stops downstream models
    ),
)
