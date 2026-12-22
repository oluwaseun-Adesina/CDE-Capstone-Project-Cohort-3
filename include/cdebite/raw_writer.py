"""Write raw data to the lake as Parquet, with load metadata.

The raw layer stays raw: values are not cleaned here. The only change is
column names converted to snake_case, so Parquet and Snowflake accept them.
"""

from __future__ import annotations

import io
import re
from datetime import UTC, datetime

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

METADATA_COLUMNS = ("_loaded_at", "_batch_id", "_source_system", "_source_object")


def snake_case(name: str) -> str:
    """'Order ID ' -> 'order_id', 'placedAt' -> 'placed_at'."""
    name = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name.strip())
    name = re.sub(r"[^0-9a-zA-Z]+", "_", name)
    return name.strip("_").lower() or "unnamed"


def normalise_columns(table: pa.Table) -> pa.Table:
    seen: dict[str, int] = {}
    names = []
    for raw in table.column_names:
        name = snake_case(raw)
        if name in seen:  # two headers collapse to the same name
            seen[name] += 1
            name = f"{name}_{seen[name]}"
        else:
            seen[name] = 0
        names.append(name)
    return table.rename_columns(names)


def add_metadata(
    table: pa.Table, batch_id: str, source_system: str, source_object: str
) -> pa.Table:
    n = table.num_rows
    loaded_at = datetime.now(UTC)
    for name, value, typ in (
        ("_loaded_at", loaded_at, pa.timestamp("us", tz="UTC")),
        ("_batch_id", batch_id, pa.string()),
        ("_source_system", source_system, pa.string()),
        ("_source_object", source_object, pa.string()),
    ):
        if name in table.column_names:
            table = table.drop_columns([name])
        table = table.append_column(name, pa.array([value] * n, type=typ))
    return table


def write_parquet(sess: boto3.Session, bucket: str, key: str, table: pa.Table) -> str:
    """Write one Parquet object. The same key on a rerun overwrites it (idempotent)."""
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    sess.client("s3").put_object(Bucket=bucket, Key=key, Body=buf.getvalue())
    return f"s3://{bucket}/{key}"


def safe_batch_id(run_id: str) -> str:
    """Airflow run_ids contain ':' and '+'; keep S3 keys clean."""
    return re.sub(r"[^A-Za-z0-9_-]", "_", run_id)
