# CDEBite Unified Data Platform

Multi-source ingestion and dimensional modelling for **CDEBite**, an on-demand food
delivery platform operating in Lisbon, Porto, Braga and Coimbra.

> The original assignment brief is in [`docs/BRIEF.md`](docs/BRIEF.md).
> Source profiling results are in [`docs/DISCOVERY.md`](docs/DISCOVERY.md).

## 1. Problem

Operational data is split across three disconnected places:

| Source | What | Format |
|---|---|---|
| Supabase Postgres | users, restaurants, orders, order items, payments, couriers | transactional tables |
| AWS S3 | app events (clickstream), courier GPS pings | daily-partitioned Parquet |
| Google Sheets | promo campaigns, courier shifts, restaurant contracts, support tickets | 4 manual trackers |

Because of this, leadership can't answer four questions: **profit per order**, **why deliveries are late**, **which promos bring customers back**, and **which numbers can be trusted**.

## 2. Architecture

```
Supabase PG ──┐  credentials read from AWS SSM at runtime
S3 Parquet ───┼─► Python extractors ─► s3://<raw-bucket>/raw/  (Parquet + _loaded_at, _batch_id, _source_*)
Google Sheets ┘     (Airflow tasks)           │
                                              ▼  loader: download → PUT to Snowflake internal stage → COPY INTO
                                      Snowflake RAW (record VARIANT + file metadata)
                                              ▼  dbt (Cosmos: one Airflow task per model, each followed by its tests)
                                      STAGING ─► INTERMEDIATE ─► MARTS (fct_orders, …)
                   a failure at any step ─► retries with backoff, then an alert (on_failure_callback)
```

_TODO: replace with a drawn diagram (docs/architecture.png)._

## 3. Tools and why

| Layer | Choice | Why |
|---|---|---|
| Raw lake | S3 (eu-central-1) | Same region as the sources, so no cross-region transfer |
| Warehouse | Snowflake (AWS, EU Frankfurt) | First-class dbt support; COPY load history makes reloads idempotent; VARIANT handles semi-structured JSON |
| Transform | dbt Core 1.12 | Required; tests and documentation come with it |
| Orchestration | Airflow 3.4 + astronomer-cosmos | Each dbt model and its tests become separate Airflow tasks, so they retry and alert individually |
| IaC | Terraform, state in S3 with native locking | Required; `use_lockfile` replaces the old DynamoDB lock table |
| CI/CD | GitHub Actions → Docker Hub | Required |

## 4. Repository layout

```
├── dags/                      Airflow DAGs (thin: they call the cdebite package)
├── include/cdebite/           Python package: extractors, loader, alerts, config
│   ├── extractors/            supabase.py · s3_events.py · sheets.py
│   └── loaders/snowflake.py   S3 raw → internal stage → COPY INTO RAW
├── dbt/cdebite/               dbt project (staging / intermediate / marts)
├── terraform/
│   ├── bootstrap/             state bucket (run once, local state)
│   └── main/                  raw bucket + Snowflake (state in S3)
├── scripts/discovery/         source profiling scripts used before design
├── tests/                     DAG integrity + unit tests
├── .github/workflows/         ci.yml · cd.yml
├── Dockerfile                 Airflow image + dbt in its own virtualenv
└── docker-compose.yaml        local Airflow (LocalExecutor)
```

## 5. Engineering decisions

**The raw layer stays raw.** Extractors only convert column names to snake_case and add metadata columns. All cleaning (emails, IDs such as `#UPPERCASE-UUID`, mixed date formats, casing) happens in dbt staging, where it's visible and tested.

**Internal stage instead of a storage integration.** The course IAM user can't create IAM roles (`iam:CreateRole` denied, see DISCOVERY.md), so Snowflake can't be given its own read access to S3. I had two options:
- **Embed AWS keys in a Snowflake stage.** Rejected: that key has full S3 access to the account, and it would sit in Snowflake and in Terraform state.
- **Copy files from S3 into a Snowflake internal stage with `PUT`, then `COPY INTO`.** Chosen: no AWS credentials are stored outside the pipeline. The cost is moving each file twice, which at this data size takes seconds. At terabyte scale, or with IAM access, a storage integration with an external stage would be the right choice.

**Idempotency:** a rerun never duplicates or skips data.
- Supabase: each run's `[low, high)` window is saved under its batch ID, so a rerun reads the same window and overwrites the same object.
- S3: raw keys mirror the source keys.
- Sheets: full refresh (truncate, then load).
- Loader: a manifest of loaded files (key + ETag) plus Snowflake's COPY load history.

**Incremental loading:** Supabase uses an `updated_at`/`created_at` watermark with a lookback window. S3 uses a key + ETag manifest.

**Late-arriving data:** the S3 manifest catches files that arrive late or change, whatever date partition they belong to. `ingested_at − event_timestamp` measures how late each event arrived.

**Self-healing:** if extraction succeeds but loading fails, the next run finds the files missing from the loader manifest and loads them. A stored watermark (not the scheduled date) drives extraction, so a run after downtime catches up on its own. That's why the DAGs run with `catchup=False`.

**Schema drift:** RAW tables store each row as a single `record` VARIANT column, so a new or renamed source column never breaks a load.

**Timezones:** the Snowflake service user's session timezone is pinned to UTC (Snowflake's default is America/Los_Angeles). Order times are converted to Lisbon local time before being compared with the Sheets, which are written in local time.

**Retries and alerts:** 3 retries with exponential backoff, then an alert on final failure. Tests run after each model, and a failing test stops the models downstream of it.

**Missing inputs stay visible.** When an order can't be matched to a contract or a courier shift, its margin is left NULL and flagged (`has_contract_match`, `has_shift_match`), not filled with a guess.

## 6. Assumptions (dbt vars in `dbt_project.yml`)

| Var | Value | Basis |
|---|---|---|
| `discount_funded_by_platform_pct` | `1.0` | The promo sheet doesn't say who funds discounts; assumed CDEBite pays all of it |
| `peak_hours` | `12, 13, 19, 20, 21` (Lisbon) | The shifts sheet defines a peak bonus but not peak hours; lunch and dinner assumed |
| `late_threshold_mins` | `45` | Placeholder; to be calibrated against `late_delivery` support tickets |

Courier shift pay is split evenly across the orders picked up during that shift. Shift time with no orders isn't allocated to any order.

## 7. Setup

### Prerequisites (CachyOS / Arch)
```bash
sudo pacman -S docker docker-compose docker-buildx uv aws-cli-v2 make
sudo systemctl enable --now docker && sudo usermod -aG docker $USER   # log out and back in
aws configure set region eu-central-1
```

### 1. Keys
```bash
# Pipeline service user (Airflow + dbt)
openssl genrsa 2048 | openssl pkcs8 -topk8 -nocrypt -out secrets/snowflake_rsa_key.p8
openssl rsa -in secrets/snowflake_rsa_key.p8 -pubout -out secrets/snowflake_rsa_key.pub

# Your own admin key, used by Terraform (kept outside the repo)
mkdir -p ~/.snowflake && chmod 700 ~/.snowflake
openssl genrsa 2048 | openssl pkcs8 -topk8 -nocrypt -out ~/.snowflake/tf_admin_key.p8
openssl rsa -in ~/.snowflake/tf_admin_key.p8 -pubout | grep -v "PUBLIC KEY" | tr -d '\n'; echo
```
In Snowsight: `alter user <you> set rsa_public_key = '<that one line>';`

- **Google:** create a service account with a JSON key at `secrets/google_service_account.json`, copy the 4 sheets, and share each copy with the service account's email as Viewer.

### 2. Infrastructure
```bash
cp terraform/bootstrap/terraform.tfvars.example terraform/bootstrap/terraform.tfvars   # edit
make tf-bootstrap
cp terraform/main/backend.hcl.example terraform/main/backend.hcl                       # edit
cp terraform/main/terraform.tfvars.example terraform/main/terraform.tfvars             # edit
echo "snowflake_svc_public_key = \"$(grep -v 'PUBLIC KEY' secrets/snowflake_rsa_key.pub | tr -d '\n')\"" >> terraform/main/terraform.tfvars

export SNOWFLAKE_ORGANIZATION_NAME=... SNOWFLAKE_ACCOUNT_NAME=... SNOWFLAKE_USER=<you> \
       SNOWFLAKE_ROLE=ACCOUNTADMIN SNOWFLAKE_AUTHENTICATOR=SNOWFLAKE_JWT \
       SNOWFLAKE_PRIVATE_KEY="$(cat ~/.snowflake/tf_admin_key.p8)"
make tf-plan && make tf-apply
```

### 3. Airflow
```bash
make init      # creates .env with generated Airflow keys; then fill in the rest
make up        # http://localhost:8080
```
Unpause the three `cdebite_extract_*` DAGs. `cdebite_transform_dbt` starts automatically once all three have loaded their data.

### Development
```bash
uv venv --python 3.12 && source .venv/bin/activate
uv pip install -r requirements-dev.txt && pre-commit install
make lint test
make dbt-parse     # after changing dbt models (keeps DAG parsing fast)
```

## 8. CI/CD
- **CI** (every pull request and every push to main):
  - ruff, sqlfluff, gitleaks
  - `terraform fmt` + `validate`
  - `dbt parse`
  - DAG integrity + unit tests under Airflow 3.4
- **CD** (after CI passes on main): builds the image and pushes `<user>/cdebite-airflow:{sha,latest}` to Docker Hub.
  Needs repository secrets `DOCKERHUB_USERNAME` and `DOCKERHUB_TOKEN`.

## 9. Data model
`fct_orders`: one row per order, with revenue parts, commission at the contract rate in force on the order date, courier cost, approved refunds, **net contribution margin**, prep/transit/delivery minutes, `is_late` and `delay_cause`.

_TODO: star schema diagram; dimensions._

## 10. Insights and recommendations
_TODO._

## 11. Limitations and next steps
- Runs on a local Airflow for the demo. For production: MWAA, or EC2 provisioned by Terraform; the image is unchanged.
- A storage integration and external stage would replace the PUT step if IAM role creation were available.
- Marts are full-refresh tables; incremental models (filtering on `_copied_at`) would be the next step as volume grows.
