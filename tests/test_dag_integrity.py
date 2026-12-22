"""Every DAG must import cleanly and follow the project's conventions."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
os.environ.setdefault("DBT_PROJECT_DIR", str(ROOT / "dbt" / "cdebite"))

from airflow.dag_processing.dagbag import DagBag  # noqa: E402

EXPECTED = {
    "cdebite_extract_supabase",
    "cdebite_extract_s3_events",
    "cdebite_extract_sheets",
    "cdebite_transform_dbt",
}


@pytest.fixture(scope="session")
def dagbag() -> DagBag:
    return DagBag(dag_folder=str(ROOT / "dags"))


def test_no_import_errors(dagbag: DagBag) -> None:
    assert dagbag.import_errors == {}, dagbag.import_errors


def test_expected_dags_present(dagbag: DagBag) -> None:
    assert set(dagbag.dag_ids) >= EXPECTED


@pytest.mark.parametrize("dag_id", sorted(EXPECTED))
def test_retries_and_alerts(dagbag: DagBag, dag_id: str) -> None:
    dag = dagbag.get_dag(dag_id)
    for task in dag.tasks:
        assert task.retries >= 1, f"{dag_id}.{task.task_id} has no retries"
        assert task.on_failure_callback, f"{dag_id}.{task.task_id} has no failure alert"


def test_dbt_dag_runs_on_raw_assets(dagbag: DagBag) -> None:
    dag = dagbag.get_dag("cdebite_transform_dbt")
    assert "Asset" in type(dag.timetable).__name__, "dbt DAG should be scheduled on raw assets"
    assert len(dag.tasks) > 5, "Cosmos should render one task group per dbt model"
