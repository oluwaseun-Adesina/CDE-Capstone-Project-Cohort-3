# Snowflake: warehouse, database, RAW schema, internal stage,
# roles (loader / transformer / reporter) and the pipeline service user.

resource "snowflake_warehouse" "main" {
  name                = "CDEBITE_WH"
  warehouse_size      = var.snowflake_warehouse_size
  auto_suspend        = 60 # seconds: stops burning credits between runs
  auto_resume         = "true"
  initially_suspended = true
}

resource "snowflake_database" "main" {
  name = var.snowflake_database
}

resource "snowflake_schema" "raw" {
  database = snowflake_database.main.name
  name     = "RAW"
}

# --- Internal stage -------------------------------------------------------------
# The course IAM user cannot create IAM roles, so a storage integration (Snowflake
# assuming a role to read S3 directly) is not possible here. Instead the loader
# PUTs raw files from S3 into this Snowflake-managed stage, then runs COPY INTO.
# Result: no AWS credentials are stored anywhere in Snowflake.

resource "snowflake_stage_internal" "raw" {
  name     = "CDEBITE_RAW_STAGE"
  database = snowflake_database.main.name
  schema   = snowflake_schema.raw.name
  comment  = "Landing area for raw Parquet copied from the S3 raw lake."

  encryption {
    snowflake_sse {}
  }
}

# --- Roles -------------------------------------------------------------------

resource "snowflake_account_role" "loader" {
  name    = "CDEBITE_LOADER"
  comment = "Loads raw files into RAW."
}

resource "snowflake_account_role" "transformer" {
  name    = "CDEBITE_TRANSFORMER"
  comment = "dbt: reads RAW, builds STAGING / INTERMEDIATE / MARTS."
}

resource "snowflake_account_role" "reporter" {
  name    = "CDEBITE_REPORTER"
  comment = "BI / analysts: read-only on modelled data."
}

locals {
  pipeline_roles = {
    loader      = snowflake_account_role.loader.name
    transformer = snowflake_account_role.transformer.name
    reporter    = snowflake_account_role.reporter.name
  }
}

# Roles roll up to SYSADMIN so admins can manage what they create.
resource "snowflake_grant_account_role" "to_sysadmin" {
  for_each         = local.pipeline_roles
  role_name        = each.value
  parent_role_name = "SYSADMIN"
}

resource "snowflake_grant_privileges_to_account_role" "warehouse_usage" {
  for_each          = local.pipeline_roles
  account_role_name = each.value
  privileges        = ["USAGE"]
  on_account_object {
    object_type = "WAREHOUSE"
    object_name = snowflake_warehouse.main.name
  }
}

resource "snowflake_grant_privileges_to_account_role" "database_usage" {
  for_each          = local.pipeline_roles
  account_role_name = each.value
  privileges        = ["USAGE"]
  on_account_object {
    object_type = "DATABASE"
    object_name = snowflake_database.main.name
  }
}

resource "snowflake_grant_privileges_to_account_role" "transformer_create_schema" {
  account_role_name = snowflake_account_role.transformer.name
  privileges        = ["CREATE SCHEMA"]
  on_account_object {
    object_type = "DATABASE"
    object_name = snowflake_database.main.name
  }
}

resource "snowflake_grant_privileges_to_account_role" "loader_raw_schema" {
  account_role_name = snowflake_account_role.loader.name
  privileges        = ["USAGE", "CREATE TABLE"]
  on_schema {
    schema_name = snowflake_schema.raw.fully_qualified_name
  }
}

# Internal stages use READ (LIST, COPY) and WRITE (PUT, REMOVE), not USAGE.
resource "snowflake_grant_privileges_to_account_role" "loader_stage" {
  account_role_name = snowflake_account_role.loader.name
  privileges        = ["READ", "WRITE"]
  on_schema_object {
    object_type = "STAGE"
    object_name = snowflake_stage_internal.raw.fully_qualified_name
  }
}

resource "snowflake_grant_privileges_to_account_role" "transformer_raw_schema" {
  account_role_name = snowflake_account_role.transformer.name
  privileges        = ["USAGE"]
  on_schema {
    schema_name = snowflake_schema.raw.fully_qualified_name
  }
}

resource "snowflake_grant_privileges_to_account_role" "transformer_raw_future_tables" {
  account_role_name = snowflake_account_role.transformer.name
  privileges        = ["SELECT"]
  on_schema_object {
    future {
      object_type_plural = "TABLES"
      in_schema          = snowflake_schema.raw.fully_qualified_name
    }
  }
}

# Reporter reads whatever dbt builds (schemas are created later by dbt).
resource "snowflake_grant_privileges_to_account_role" "reporter_future_schemas" {
  account_role_name = snowflake_account_role.reporter.name
  privileges        = ["USAGE"]
  on_schema {
    future_schemas_in_database = snowflake_database.main.name
  }
}

resource "snowflake_grant_privileges_to_account_role" "reporter_future_tables" {
  account_role_name = snowflake_account_role.reporter.name
  privileges        = ["SELECT"]
  on_schema_object {
    future {
      object_type_plural = "TABLES"
      in_database        = snowflake_database.main.name
    }
  }
}

resource "snowflake_grant_privileges_to_account_role" "reporter_future_views" {
  account_role_name = snowflake_account_role.reporter.name
  privileges        = ["SELECT"]
  on_schema_object {
    future {
      object_type_plural = "VIEWS"
      in_database        = snowflake_database.main.name
    }
  }
}

# --- Pipeline service user (key-pair auth only, no password) -----------------

resource "snowflake_service_user" "pipeline" {
  name              = "CDEBITE_SVC"
  comment           = "Airflow + dbt pipeline user."
  default_warehouse = snowflake_warehouse.main.name
  default_role      = snowflake_account_role.loader.name
  rsa_public_key    = var.snowflake_svc_public_key
  # Snowflake's default session timezone is America/Los_Angeles. Any timestamp
  # text without an offset would silently be read as LA time. Pin it to UTC.
  timezone = "UTC"
}

resource "snowflake_grant_account_role" "svc_roles" {
  for_each  = { loader = snowflake_account_role.loader.name, transformer = snowflake_account_role.transformer.name }
  role_name = each.value
  user_name = snowflake_service_user.pipeline.name
}
