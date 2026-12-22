from __future__ import annotations

from cdebite.loaders.snowflake import _copy_sql, files_to_upload


def test_new_and_changed_files_are_uploaded() -> None:
    in_s3 = {"a.parquet": "etag1", "b.parquet": "etag2", "c.parquet": "etag3"}
    loaded = {"a.parquet": "etag1", "b.parquet": "OLD"}
    # a: unchanged -> skip; b: re-delivered with new content -> reload; c: new -> load
    assert files_to_upload(in_s3, loaded) == ["b.parquet", "c.parquet"]


def test_nothing_to_upload_when_everything_loaded() -> None:
    same = {"a.parquet": "etag1"}
    assert files_to_upload(same, dict(same)) == []


def test_copy_uses_pattern_by_default() -> None:
    sql = _copy_sql("S3_APP_EVENTS", "@STAGE/s3/app_events/", files=None, force=False)
    assert "pattern = '.*[.]parquet'" in sql
    assert "force = true" not in sql
    assert "use_logical_type = true" in sql  # Parquet timestamps stay timestamps


def test_sheets_full_refresh_forces_one_file() -> None:
    sql = _copy_sql(
        "SHEETS_SUPPORT_TICKETS",
        "@STAGE/sheets/support_tickets/",
        files=["load_date=2026-12-21/run_1.parquet"],
        force=True,
    )
    assert "files = ('load_date=2026-12-21/run_1.parquet')" in sql
    assert "force = true" in sql
