"""Load raw Parquet from the S3 raw lake into Snowflake RAW tables.

Why an internal stage: the course IAM user cannot create IAM roles, so Snowflake
cannot be given its own read access to S3 (storage integration). Instead, this
loader copies each raw file from S3 into a Snowflake internal stage with PUT,
then runs COPY INTO. No AWS credentials are ever stored in Snowflake.

Flow per (source, entity):
  1. list raw files in S3 and compare with a manifest of files already loaded
  2. download new/changed files and PUT them into the stage (same relative path)
  3. COPY INTO RAW.<SOURCE>_<ENTITY>   (Snowflake skips files it already loaded)
  4. record the loaded files in the manifest

Self-healing: if a run fails after extraction, the next run sees the files
missing from the manifest and loads them. Reruns never double-load.

Re-delivered files: when a file's content changes (new ETag), its old rows are
deleted from RAW before the new version is loaded, in one transaction. Without
this, rows removed from the new version would linger in RAW forever.

Each raw table is (record VARIANT + file metadata), so schema drift in the
sources never breaks a load; staging models pick fields out of `record`.
Sheets are full refresh: truncate, then force-load only the newest file.
"""

from __future__ import annotations

import logging
import tempfile
from pathlib import Path
from typing import Any

import snowflake.connector

from cdebite.aws import read_json, session, write_json
from cdebite.config import Settings

log = logging.getLogger(__name__)


def connect(settings: Settings):
    return snowflake.connector.connect(
        account=settings.sf_account,
        user=settings.sf_user,
        authenticator="SNOWFLAKE_JWT",
        private_key_file=settings.sf_private_key_path,
        role=settings.sf_loader_role,
        warehouse=settings.sf_warehouse,
        database=settings.sf_database,
        schema=settings.sf_raw_schema,
        session_parameters={"QUERY_TAG": "cdebite_loader"},
    )


def files_to_upload(in_s3: dict[str, str], loaded: dict[str, str]) -> list[str]:
    """Keys that are new, or whose content changed (different ETag), since last load."""
    return sorted(k for k, etag in in_s3.items() if loaded.get(k) != etag)


def _list_raw(s3, bucket: str, prefix: str) -> dict[str, str]:
    found: dict[str, str] = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                found[obj["Key"]] = obj["ETag"].strip('"')
    return found


def _table_ddl(table: str) -> str:
    return f"""
        create table if not exists {table} (
            record variant,
            _source_file string,
            _source_file_row number,
            _copied_at timestamp_ltz
        )"""


def _copy_sql(table: str, stage_path: str, files: list[str] | None, force: bool) -> str:
    if files:
        quoted = ", ".join(f"'{f}'" for f in files)
        selector = f"files = ({quoted})"
    else:
        selector = "pattern = '.*[.]parquet'"
    return f"""
        copy into {table} (record, _source_file, _source_file_row, _copied_at)
        from (
            select $1, metadata$filename, metadata$file_row_number, current_timestamp()
            from {stage_path}
        )
        {selector}
        file_format = (type = parquet use_logical_type = true)
        on_error = abort_statement
        {"force = true" if force else ""}"""


def copy_into_raw(
    source: str,
    entity: str,
    settings: Settings,
    only_key: str | None = None,
    full_refresh: bool = False,
) -> dict[str, Any]:
    """Load raw/<source>/<entity>/... into RAW.<SOURCE>_<ENTITY>.

    only_key: load just this one raw key (used by sheets full refresh).
    """
    table = f"{source}_{entity}".upper()
    raw_prefix = f"{settings.raw_prefix}/{source}/{entity}/"
    stage_root = f"@{settings.sf_stage}/{source}/{entity}"

    s3_sess = session(settings.target_aws_profile, settings.aws_region)
    s3 = s3_sess.client("s3")
    manifest_key = f"{settings.state_prefix}/loader/{source}_{entity}.json"
    loaded: dict[str, str] = read_json(s3_sess, settings.raw_bucket, manifest_key, {})

    in_s3 = _list_raw(s3, settings.raw_bucket, raw_prefix)
    todo = [only_key] if only_key else files_to_upload(in_s3, loaded)
    log.info("%s: %d raw files in S3, %d to upload", table, len(in_s3), len(todo))

    rows_loaded = 0
    with connect(settings) as conn, conn.cursor() as cur, tempfile.TemporaryDirectory() as tmp:
        cur.execute(_table_ddl(table))

        relative_paths: list[str] = []
        for key in todo:
            relative = key[len(raw_prefix) :]  # e.g. year=2026/month=10/day=01/part-000.parquet
            local = Path(tmp) / relative
            local.parent.mkdir(parents=True, exist_ok=True)
            s3.download_file(settings.raw_bucket, key, str(local))
            parent = Path(relative).parent.as_posix()
            target = f"{stage_root}/" if parent == "." else f"{stage_root}/{parent}/"
            # Quoted: partition folders contain '='. Parquet is already compressed,
            # so AUTO_COMPRESS=FALSE keeps the file exactly as it is.
            cur.execute(f"put 'file://{local}' '{target}' auto_compress = false overwrite = true")
            relative_paths.append(relative)
            local.unlink()

        # Files loaded before whose content changed: remove their old rows first,
        # so rows dropped from the new version don't linger in RAW. Done in the
        # same transaction as the COPY, so a failure leaves RAW unchanged.
        redelivered = [k[len(raw_prefix) :] for k in todo if k in loaded]
        cur.execute("begin")
        for relative in redelivered:
            cur.execute(f"delete from {table} where endswith(_source_file, %s)", (relative,))
        if redelivered:
            log.info("%s: replacing rows from %d re-delivered files", table, len(redelivered))

        if full_refresh:
            cur.execute(f"delete from {table}")  # not TRUNCATE: TRUNCATE commits immediately

        if todo or not loaded:
            cur.execute(
                _copy_sql(
                    table,
                    f"{stage_root}/",
                    files=relative_paths if only_key else None,
                    force=full_refresh,
                )
            )
            for row in cur.fetchall():
                if len(row) > 3 and isinstance(row[3], int):  # rows_loaded column
                    rows_loaded += row[3]
        cur.execute("commit")

    # Only now, after COPY succeeded, mark the files as loaded.
    for key in todo:
        if key in in_s3:
            loaded[key] = in_s3[key]
    write_json(s3_sess, settings.raw_bucket, manifest_key, loaded)

    log.info("%s: uploaded %d files, loaded %d rows", table, len(todo), rows_loaded)
    return {"table": table, "files_uploaded": len(todo), "rows_loaded": rows_loaded}
