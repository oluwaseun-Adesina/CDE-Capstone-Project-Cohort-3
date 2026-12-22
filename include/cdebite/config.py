"""Central configuration, read from environment variables (see .env.example).

Nothing here is a secret: credentials come from AWS SSM, mounted key files,
or the AWS profile at runtime.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(name: str, default: str | None = None) -> str:
    value = os.getenv(name, default)
    if value is None:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


@dataclass(frozen=True)
class SupabaseTable:
    """One transactional table and how to pull it incrementally."""

    entity: str  # name used in the lake and warehouse (snake_case)
    table: str  # physical table name in Postgres (check the real casing!)
    cursor_column: str | None  # None = full reload every run


# Incremental cursors follow the columns the brief gives each table.
SUPABASE_TABLES: dict[str, SupabaseTable] = {
    t.entity: t
    for t in [
        SupabaseTable("users", "users", "updated_at"),
        SupabaseTable("restaurants", "restaurants", "updated_at"),
        SupabaseTable("orders", "orders", "updated_at"),
        SupabaseTable("order_items", "order_items", "created_at"),
        SupabaseTable("payments", "payments", "updated_at"),
        SupabaseTable("couriers", "couriers", None),
    ]
}

S3_ENTITIES = ["app_events", "driver_gps_pings"]

SHEET_ENTITIES = [
    "promo_campaigns",
    "courier_shifts",
    "restaurant_contracts",
    "support_tickets",
]


@dataclass(frozen=True)
class Settings:
    # AWS
    aws_region: str = field(default_factory=lambda: _env("AWS_DEFAULT_REGION", "eu-central-1"))
    # Profile with access to the course bucket + SSM (may differ from your own account)
    source_aws_profile: str | None = field(default_factory=lambda: os.getenv("SOURCE_AWS_PROFILE"))
    # Profile that owns your raw bucket
    target_aws_profile: str | None = field(default_factory=lambda: os.getenv("TARGET_AWS_PROFILE"))

    # Sources
    supabase_ssm_param: str = field(
        default_factory=lambda: _env(
            "SUPABASE_SSM_PARAM", "/production/supabase/database/credentials"
        )
    )
    # Schema holding the business tables (they were not in "public" during discovery)
    supabase_schema: str = field(default_factory=lambda: _env("SUPABASE_SCHEMA", "public"))
    supabase_lookback_minutes: int = field(
        default_factory=lambda: int(_env("SUPABASE_LOOKBACK_MINUTES", "1440"))
    )
    source_bucket: str = field(
        default_factory=lambda: _env("SOURCE_BUCKET", "cde-capstone-project")
    )
    # Prefix per S3 entity inside the source bucket, e.g. "app_events/"
    source_prefixes: dict[str, str] = field(
        default_factory=lambda: {
            "app_events": _env("SOURCE_PREFIX_APP_EVENTS", "cdebite/app_events/"),
            "driver_gps_pings": _env("SOURCE_PREFIX_DRIVER_GPS_PINGS", "cdebite/driver_gps_pings/"),
        }
    )
    s3_max_files_per_run: int = field(
        default_factory=lambda: int(_env("S3_MAX_FILES_PER_RUN", "500"))
    )
    google_sa_key_path: str = field(
        default_factory=lambda: _env(
            "GOOGLE_SA_KEY_PATH", "/opt/airflow/secrets/google_service_account.json"
        )
    )
    # Spreadsheet ID per sheet entity (the long ID in the sheet URL)
    sheet_ids: dict[str, str] = field(
        default_factory=lambda: {e: os.getenv(f"SHEET_ID_{e.upper()}", "") for e in SHEET_ENTITIES}
    )

    # Raw lake
    raw_bucket: str = field(default_factory=lambda: _env("RAW_BUCKET", "cdebite-raw-change-me"))
    raw_prefix: str = field(default_factory=lambda: _env("RAW_PREFIX", "raw"))
    state_prefix: str = field(default_factory=lambda: _env("STATE_PREFIX", "_state"))

    # Snowflake
    sf_account: str = field(default_factory=lambda: _env("SNOWFLAKE_ACCOUNT", ""))
    sf_user: str = field(default_factory=lambda: _env("SNOWFLAKE_USER", "CDEBITE_SVC"))
    sf_private_key_path: str = field(
        default_factory=lambda: _env(
            "SNOWFLAKE_PRIVATE_KEY_PATH", "/opt/airflow/secrets/snowflake_rsa_key.p8"
        )
    )
    sf_loader_role: str = field(
        default_factory=lambda: _env("SNOWFLAKE_LOADER_ROLE", "CDEBITE_LOADER")
    )
    sf_warehouse: str = field(default_factory=lambda: _env("SNOWFLAKE_WAREHOUSE", "CDEBITE_WH"))
    sf_database: str = field(default_factory=lambda: _env("SNOWFLAKE_DATABASE", "CDEBITE"))
    sf_raw_schema: str = field(default_factory=lambda: _env("SNOWFLAKE_RAW_SCHEMA", "RAW"))
    # Internal stage (see loaders/snowflake.py for why it is internal)
    sf_stage: str = field(default_factory=lambda: _env("SNOWFLAKE_STAGE", "CDEBITE_RAW_STAGE"))

    # Alerts
    slack_webhook_url: str | None = field(default_factory=lambda: os.getenv("SLACK_WEBHOOK_URL"))


def get_settings() -> Settings:
    return Settings()
