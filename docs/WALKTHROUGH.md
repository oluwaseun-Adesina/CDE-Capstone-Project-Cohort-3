# Code walkthrough: read this in order

For each file: what it does, the one decision to understand, and the question a
reviewer is likely to ask. If you can answer every question in your own words,
you can defend the project.

Suggested time: ~3 hours spread over the build, one section before each step.

---

## 1. Infrastructure: `terraform/`

### `bootstrap/main.tf`
**What:** creates the S3 bucket that stores Terraform state. Versioned, encrypted, public access blocked, `prevent_destroy`.
**Decision:** this folder keeps its own state **locally**, because a bucket can't store the state that creates it.
**Likely question:** *"Why is state remote at all?"* → It survives a lost laptop, CI can use it, it's encrypted, and locking stops two applies corrupting it.

### `main/versions.tf`
**What:** provider versions, the partial S3 backend (`backend.hcl`), `default_tags`.
**Decision:** `use_lockfile = true` gives native S3 state locking (Terraform 1.10+), so no DynamoDB table is needed.
**Likely question:** *"Why are there no Snowflake credentials in the code?"* → The provider reads them from `SNOWFLAKE_*` environment variables, so the repo can be public.

### `main/s3.tf`
**What:** the raw lake bucket.
**Decision:** the lifecycle rule deletes overwritten versions after 30 days. Reruns overwrite files by design (that's idempotency), so without the rule versioning would keep every copy forever.
**Likely question:** *"Why versioning on a raw bucket?"* → An accidental overwrite or delete of raw data can be undone.

### `main/snowflake.tf`
**What:** warehouse (auto-suspends after 60 seconds), database, RAW schema, internal stage, three roles, grants, service user.
**Decisions:**
- **Internal stage.** The course user can't create IAM roles, so Snowflake can't read S3 itself. The alternative, AWS keys stored in a stage, would put an account-wide S3 key inside Snowflake.
- **Three roles (loader / transformer / reporter):** least privilege. The loader can't touch the marts; the reporter can't change anything.
- **Future grants:** the tables don't exist yet when Terraform runs, so they get their permissions automatically when created.
- **Service user:** key-pair only (no password), with its session timezone pinned to UTC.

**Likely question:** *"One service user with two roles: is that real separation?"* → Each session uses exactly one role (the loader connects as LOADER, dbt as TRANSFORMER). Two separate users would be stricter, and that's the production upgrade.

---

## 2. Python package: `include/cdebite/`

### `config.py`
**What:** every setting, read from environment variables. The table list with each table's incremental column.
**Decision:** no secrets in config. Credentials come from SSM, mounted key files, or the AWS profile.

### `aws.py`
**What:** boto3 sessions, reading the SSM secret, reading and writing JSON state files in S3.
**Decision:** state (watermarks, manifests) lives **in S3**, not in Airflow, so it survives an Airflow database reset.

### `raw_writer.py`
**What:** snake_case column names, adds metadata columns (`_loaded_at`, `_batch_id`, `_source_system`, `_source_object`), writes Parquet to S3.
**Decision:** **raw stays raw.** Values are never cleaned here.
**Likely question:** *"Why not clean emails at ingestion?"* → You'd lose the evidence of what the mess looked like, and couldn't re-clean if the rule changes. Cleaning in dbt is visible, versioned and tested.

### `extractors/supabase.py`
**What:** incremental pull per table using a watermark (`updated_at`, or `created_at` for order items), with a lookback window.
**Decisions:**
- **Window per batch:** the `[low, high)` window is saved under the Airflow run's batch ID, so a rerun of the same run reads the same window and overwrites the same file.
- **`high = now()` from the database**, not the laptop clock, so clock drift can't skip rows.
- **Lookback (default 24 h):** re-reads recent rows to catch late commits. The duplicates this creates are removed in staging.

**Likely question:** *"What if the job fails halfway?"* → The watermark only advances after the file is written. A retry reuses the saved window.

### `extractors/s3_events.py`
**What:** copies event Parquet from the course bucket to the raw lake.
**Decision:** a **key + ETag manifest** instead of "yesterday's partition". New *or changed* files are ingested whatever date they belong to. That's how late-arriving partitions are handled.
**Likely question:** *"What's an ETag?"* → A fingerprint of the file's content. If it changes, the file was re-delivered with new content.

### `extractors/sheets.py`
**What:** full refresh of each sheet, every cell read as displayed text.
**Decision:** `FORMATTED_VALUE` stops a column from mixing date serial numbers with strings. Typing happens in dbt.

### `loaders/snowflake.py`
**What:** S3 raw → download → `PUT` to the internal stage → `COPY INTO RAW.<SOURCE>_<ENTITY>`.
**Decisions:**
- **Manifest of loaded files + COPY load history:** reruns never double-load.
- **Manifest updated only after COPY succeeds:** if a load fails, the next run picks the files up again (self-healing).
- **RAW = `record VARIANT`:** schema drift never breaks a load.
- **`use_logical_type = true`:** Parquet timestamps arrive as timestamps, not numbers.

**Likely question:** *"Why move each file twice?"* → The IAM constraint. Seconds at this size. At terabyte scale, or with IAM access, an external stage.

### `alerts.py` and `dag_defaults.py`
**What:** failure callback (log + optional Slack), retries with exponential backoff, the three raw **assets**.

---

## 3. Orchestration: `dags/`

### `cdebite_extract_*.py` (three files)
**What:** `extract` (one mapped task per table/entity) → `load` → `publish`, which marks the asset as updated.
**Decisions:**
- **Dynamic task mapping:** each table gets its own task, so one failing table doesn't block the others.
- **`catchup=False`:** the watermark, not the schedule, decides what gets read, so missed runs need no backfill.

**Likely question:** *"Your laptop was off for two days. What happens?"* → The next run reads everything since the last watermark. Nothing is lost and nothing needs backfilling.

### `cdebite_transform_dbt.py`
**What:** Cosmos turns the dbt project into Airflow tasks: one per model, each followed by its tests. It runs when **all three** raw assets have updated.
**Decision:** it parses from `manifest.json`, so DAG parsing takes under a second.
**Likely question:** *"Why not one `dbt build` task?"* → Per-model retries and failures, and a failing test visibly stops only the models downstream of it.

---

## 4. Transformation: `dbt/cdebite/`

### `dbt_project.yml`
The **assumptions live in vars** (discount funding, peak hours, late threshold), so they can change without touching the model SQL.

### `macros/cleaning.sql`
`parse_timestamp` (tries several formats), `clean_id` (`'#C2C37A5D-…'` → `'c2c37a5d-…'`), `clean_email`, `parse_number`, `to_business_tz`.

### Staging (`models/staging/`)
One model per source table. Picks typed fields out of `record`, cleans them, and **deduplicates with `qualify row_number()`**: latest `updated_at` wins.
**Likely question:** *"Where do the duplicates come from?"* → The lookback window on purpose, plus reruns. Staging is where they're resolved.

### Intermediate (`models/intermediate/`)
- `int_orders__commission`: **point-in-time join**, the contract in force on the Lisbon-local order date. Not today's rate.
- `int_orders__refunds`: approved refunds summed per order.
- `int_orders__courier_cost`: matches each order to the courier's shift. Shift pay is split evenly across the orders in that shift, plus a peak bonus.

### Marts (`models/marts/fct_orders.sql`)
**Net contribution margin** = commission + delivery fee − discount (CDEBite's share) − courier cost − approved refunds.
**Decision:** NULL margin + flags when a contract or shift can't be matched. Never a guess.
**Likely questions:**
- *"Why commission on the full subtotal?"* → CDEBite funds the discount (assumption), so the restaurant's commission isn't reduced.
- *"How do you attribute a late delivery?"* → If prep time ≥ transit time, it's the kitchen; otherwise it's delivery. That's simple and explainable, and you can name its limits.

### Tests (`_staging.yml`, `_marts.yml`)
Uniqueness, not-null, relationships (warn), accepted values, ranges, contracts not overlapping (`mutually_exclusive_ranges`), totals reconciling, refunds ≤ order total.
**Likely question:** *"Why are some tests `warn`?"* → They flag known source mess, such as orphaned tickets, without stopping the pipeline. Hard failures are kept for things that would make the numbers wrong.

---

## 5. Packaging and CI/CD
- **`Dockerfile`:** Airflow image; dbt in a **separate virtualenv** (their dependencies conflict); `dbt parse` at build time so DAG parsing is fast.
- **`docker-compose.yaml`:** local Airflow 3 (API server, scheduler, DAG processor, Postgres). `~/.aws` and `secrets/` are mounted read-only; no secrets in the image.
- **`ci.yml`:** lint (ruff, sqlfluff), gitleaks, Terraform validate, `dbt parse`, DAG + unit tests.
- **`cd.yml`:** after CI passes on main, builds and pushes the image to Docker Hub.

---

## Rapid-fire practice
1. Walk through one order from Supabase to `fct_orders`, naming every file it passes through.
2. What makes a rerun safe at each stage: extract, load, dbt?
3. Which three assumptions would change the margin most, and where would you change them?
4. Name one thing you'd do differently with more time, and why.
