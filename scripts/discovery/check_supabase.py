"""Discovery: reach Supabase using the SSM secret, then profile the tables.

Run:  python scripts/discovery/check_supabase.py            (lists all schemas)
      SUPABASE_SCHEMA=<name> python scripts/discovery/check_supabase.py
"""

import json
import os

import boto3
import psycopg
from psycopg import sql

PROFILE = None  # None = default AWS profile
PARAM = "/production/supabase/database/credentials"
SCHEMA = os.getenv("SUPABASE_SCHEMA")  # unset = list every schema first


def get_conninfo() -> str:
    ssm = boto3.Session(profile_name=PROFILE, region_name="eu-central-1").client("ssm")
    raw = ssm.get_parameter(Name=PARAM, WithDecryption=True)["Parameter"]["Value"]
    s = {k.lower(): v for k, v in json.loads(raw).items()}
    return (
        f"host={s.get('host')} port={s.get('port', 5432)} "
        f"dbname={s.get('dbname') or s.get('database') or 'postgres'} "
        f"user={s.get('username') or s.get('user')} password={s.get('password')} "
        "sslmode=require"
    )


if __name__ == "__main__":
    with psycopg.connect(get_conninfo(), connect_timeout=15) as conn:
        print("Connected. Server time:", conn.execute("select now()").fetchone()[0])
        print("Session timezone:", conn.execute("show timezone").fetchone()[0])

        print("\n--- every table and view visible to this user ---")
        for schema, name, kind in conn.execute(
            "select table_schema, table_name, table_type from information_schema.tables "
            "where table_schema not in ('pg_catalog', 'information_schema') order by 1, 2"
        ):
            print(f"  {schema}.{name}  ({kind})")

        if not SCHEMA:
            print("\nSet SUPABASE_SCHEMA=<schema> and rerun to profile that schema's tables.")
            raise SystemExit

        tables = [
            r[0]
            for r in conn.execute(
                "select table_name from information_schema.tables "
                "where table_schema = %s order by 1",
                (SCHEMA,),
            )
        ]
        print(f"\n--- {SCHEMA}: row counts and columns ---")
        for t in tables:
            ident = sql.Identifier(SCHEMA, t)
            n = conn.execute(sql.SQL("select count(*) from {}").format(ident)).fetchone()[0]
            cols = conn.execute(
                "select column_name, data_type from information_schema.columns "
                "where table_schema = %s and table_name = %s order by ordinal_position",
                (SCHEMA, t),
            ).fetchall()
            print(f"\n  {t}: {n:,} rows")
            print("    " + ", ".join(f"{c} ({d})" for c, d in cols))

        orders = next((t for t in tables if t.lower() == "orders"), None)
        if orders:
            o = sql.Identifier(SCHEMA, orders)
            print("\n--- order_status values (quoted, so stray spaces/casing show) ---")
            query = sql.SQL("select order_status, count(*) from {} group by 1 order by 2 desc")
            for status, n in conn.execute(query.format(o)):
                print(f"  {status!r}: {n:,}")
            print("\n--- placed_at range ---")
            query = sql.SQL("select min(placed_at), max(placed_at) from {}")
            print("  ", conn.execute(query.format(o)).fetchone())
