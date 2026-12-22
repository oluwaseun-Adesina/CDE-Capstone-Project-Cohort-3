"""Incremental extraction from Supabase Postgres into the raw lake.

Idempotency: the window [low, high) used by each Airflow run is saved in the
state file under that run's batch_id. A rerun of the same run reuses the same
window and overwrites the same S3 key, so it never skips or duplicates rows.
"""

from __future__ import annotations

import json
import logging
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import psycopg
import pyarrow as pa
from psycopg import sql

from cdebite.aws import get_ssm_secret, read_json, session, write_json
from cdebite.config import SUPABASE_TABLES, Settings
from cdebite.raw_writer import add_metadata, normalise_columns, write_parquet

log = logging.getLogger(__name__)
EPOCH = "1970-01-01T00:00:00+00:00"
MAX_BATCHES_KEPT = 100


def _conninfo(secret: dict[str, Any] | str) -> str:
    """Accept either a postgres URI or a JSON object with the usual keys."""
    if isinstance(secret, str):
        return secret
    s = {k.lower(): v for k, v in secret.items()}
    parts = {
        "host": s.get("host") or s.get("hostname"),
        "port": s.get("port", 5432),
        "dbname": s.get("dbname") or s.get("database") or s.get("db") or "postgres",
        "user": s.get("user") or s.get("username"),
        "password": s.get("password"),
        "sslmode": s.get("sslmode", "require"),
    }
    missing = [k for k in ("host", "user", "password") if not parts[k]]
    if missing:
        raise ValueError(f"SSM secret is missing keys: {missing}. Keys found: {list(s)}")
    return " ".join(f"{k}={v}" for k, v in parts.items())


def _py(value: Any) -> Any:
    """Make driver values Arrow-friendly without changing their meaning."""
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, Decimal):
        return str(value)  # keep exact; cast in dbt
    if isinstance(value, (dict, list)):
        return json.dumps(value, default=str)
    return value


def extract_table(entity: str, batch_id: str, settings: Settings) -> dict[str, Any]:
    spec = SUPABASE_TABLES[entity]
    src = session(settings.source_aws_profile, settings.aws_region)
    tgt = session(settings.target_aws_profile, settings.aws_region)

    state_key = f"{settings.state_prefix}/supabase/{entity}.json"
    state = read_json(tgt, settings.raw_bucket, state_key, {"watermark": EPOCH, "batches": {}})

    conninfo = _conninfo(get_ssm_secret(src, settings.supabase_ssm_param))
    with psycopg.connect(conninfo, connect_timeout=30) as conn:
        if batch_id in state["batches"]:  # rerun of the same Airflow run
            low = state["batches"][batch_id]["low"]
            high = state["batches"][batch_id]["high"]
        else:
            low = state["watermark"]
            high = conn.execute("select now()").fetchone()[0].isoformat()

        table_ident = sql.Identifier(settings.supabase_schema, spec.table)
        if spec.cursor_column:
            col = sql.Identifier(spec.cursor_column)
            query = sql.SQL(
                "select * from {t} where {c} >= %(low)s::timestamptz - %(lookback)s::interval "
                "and {c} < %(high)s::timestamptz"
            ).format(t=table_ident, c=col)
            params = {
                "low": low,
                "high": high,
                "lookback": f"{settings.supabase_lookback_minutes} minutes",
            }
        else:
            query = sql.SQL("select * from {t}").format(t=table_ident)
            params = {}

        with conn.cursor(name=f"cdebite_{entity}") as cur:  # server-side cursor
            cur.itersize = 20_000
            cur.execute(query, params)
            columns = [d.name for d in cur.description]
            rows = [tuple(_py(v) for v in row) for row in cur]

    table = pa.Table.from_pylist([dict(zip(columns, r, strict=True)) for r in rows])
    if table.num_columns == 0:  # no rows: keep the schema so downstream stays happy
        table = pa.table({c: pa.array([], type=pa.string()) for c in columns})
    table = add_metadata(normalise_columns(table), batch_id, "supabase", spec.table)

    load_date = datetime.now(UTC).date().isoformat()
    key = f"{settings.raw_prefix}/supabase/{entity}/load_date={load_date}/{batch_id}.parquet"
    if batch_id in state["batches"]:
        key = state["batches"][batch_id]["key"]  # overwrite the same object on rerun
    uri = write_parquet(tgt, settings.raw_bucket, key, table)

    state["batches"][batch_id] = {"low": low, "high": high, "key": key, "rows": table.num_rows}
    if spec.cursor_column:
        state["watermark"] = max(state["watermark"], high, key=datetime.fromisoformat)
    # keep the state file small
    if len(state["batches"]) > MAX_BATCHES_KEPT:
        for old in sorted(state["batches"])[:-MAX_BATCHES_KEPT]:
            state["batches"].pop(old)
    write_json(tgt, settings.raw_bucket, state_key, state)

    log.info("supabase.%s: %s rows -> %s (window %s .. %s)", entity, table.num_rows, uri, low, high)
    return {"entity": entity, "key": key, "rows": table.num_rows}
