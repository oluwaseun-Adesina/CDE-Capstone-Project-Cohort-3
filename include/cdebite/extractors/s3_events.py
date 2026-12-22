"""Copy event/telemetry Parquet from the course bucket into the raw lake.

Late-arriving partitions: instead of reading "yesterday's partition", every run
lists the whole prefix and compares it with a manifest of keys + ETags already
processed. Anything new or changed is ingested, whatever date it belongs to.
Raw keys mirror the source keys, so a rerun overwrites rather than duplicates.
"""

from __future__ import annotations

import io
import logging
from typing import Any

import pyarrow.parquet as pq

from cdebite.aws import read_json, session, write_json
from cdebite.config import Settings
from cdebite.raw_writer import add_metadata, normalise_columns, write_parquet

log = logging.getLogger(__name__)


def _list_parquet(s3, bucket: str, prefix: str) -> dict[str, str]:
    objects: dict[str, str] = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                objects[obj["Key"]] = obj["ETag"].strip('"')
    return objects


def extract_entity(entity: str, batch_id: str, settings: Settings) -> dict[str, Any]:
    src = session(settings.source_aws_profile, settings.aws_region)
    tgt = session(settings.target_aws_profile, settings.aws_region)
    src_s3 = src.client("s3")
    prefix = settings.source_prefixes[entity]

    manifest_key = f"{settings.state_prefix}/s3/{entity}_manifest.json"
    manifest: dict[str, str] = read_json(tgt, settings.raw_bucket, manifest_key, {})

    available = _list_parquet(src_s3, settings.source_bucket, prefix)
    pending = sorted(k for k, etag in available.items() if manifest.get(k) != etag)
    redelivered = sum(1 for k in pending if k in manifest)  # changed after we first saw it
    todo = pending[: settings.s3_max_files_per_run]
    log.info(
        "%s: %d objects in source, %d new/changed (%d re-delivered), processing %d this run",
        entity,
        len(available),
        len(pending),
        redelivered,
        len(todo),
    )

    written: list[str] = []
    rows = 0
    try:
        for key in todo:
            body = src_s3.get_object(Bucket=settings.source_bucket, Key=key)["Body"].read()
            table = pq.read_table(io.BytesIO(body))
            table = add_metadata(normalise_columns(table), batch_id, "s3", key)
            relative = key[len(prefix) :].lstrip("/")  # keeps year=/month=/day= partitions
            raw_key = f"{settings.raw_prefix}/s3/{entity}/{relative}"
            write_parquet(tgt, settings.raw_bucket, raw_key, table)
            manifest[key] = available[key]
            written.append(raw_key)
            rows += table.num_rows
    finally:
        # Save progress even if a file fails, so the retry resumes where it stopped.
        write_json(tgt, settings.raw_bucket, manifest_key, manifest)

    return {"entity": entity, "files": len(written), "rows": rows, "keys": written}
