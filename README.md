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

```mermaid
flowchart LR
    subgraph Sources
        PG[(Supabase Postgres<br/>6 tables)]
        SRC[(S3 course bucket<br/>app events · GPS pings)]
        GS[Google Sheets<br/>4 trackers]
    end
    SSM[[AWS SSM<br/>DB credentials]] -.-> EX
    PG --> EX
    SRC --> EX
    GS --> EX
    EX[Python extractors] --> RAW[(S3 raw lake<br/>Parquet + metadata)]
    RAW -->|PUT + COPY INTO| SF[(Snowflake RAW<br/>VARIANT)]
    SF --> STG[dbt staging] --> INT[dbt intermediate] --> MART[dbt marts<br/>fct_orders]
    AF{{Airflow 3 + Cosmos}} -.orchestrates.-> EX
    AF -.-> STG
    TF{{Terraform}} -.provisions.-> RAW
    TF -.-> SF
```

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
- Sheets: full refresh (delete, then load, in one transaction).
- Loader: a manifest of loaded files (key + ETag) plus Snowflake's COPY load history.
- Re-delivered files: when a file's content changes, its old rows are deleted from RAW (matched on `_source_file`) before the new version loads, in the same transaction. Rows removed from the source never linger.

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
| `late_threshold_mins` | `56` | Slowest 25% of deliveries (p75). Complaint data can't calibrate it: orders refunded for late delivery had a median of 47 min vs 48 min for all others, so customers likely judge against a promised ETA the data doesn't contain |

**Courier cost** = active minutes (pickup → delivery) × hourly rate (+ peak bonus). The rate comes from the matched shift, else the courier's average rate, else the overall average. Idle shift time is excluded: contribution margin counts variable costs only.

Why this method: 81% of pickups fall outside any recorded shift. Spreading whole-shift pay across only the orders that did match produced **−€46/order**; the active-time method gives **+€9.34**. The data was the same, only the method changed.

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
```mermaid
flowchart LR
    subgraph RAW
        r1[supabase_orders]
        r2[sheets_restaurant_contracts]
        r3[sheets_support_tickets]
        r4[sheets_courier_shifts]
    end
    r1 --> s1[stg_supabase__orders]
    r2 --> s2[stg_sheets__restaurant_contracts]
    r3 --> s3[stg_sheets__support_tickets]
    r4 --> s4[stg_sheets__courier_shifts]
    s1 --> i1[int_orders__commission]
    s2 --> i1
    s3 --> i2[int_orders__refunds]
    s1 --> i3[int_orders__courier_cost]
    s4 --> i3
    s1 --> F[(fct_orders)]
    i1 --> F
    i2 --> F
    i3 --> F
```

**`fct_orders`**: grain **one row per order** (15,500 rows, October 2026).

| Group | Columns |
|---|---|
| Keys | `order_id`, `user_id`, `restaurant_id`, `courier_id`, `contract_id`, `shift_id`, `promo_code` |
| Time | `placed_at`, `placed_at_local`, `order_date_local`, `picked_up_at`, `delivered_at` |
| Money | `subtotal_amount`, `delivery_fee`, `discount_amount`, `total_amount`, `commission_rate`, `commission_amount`, `platform_discount_cost`, `courier_cost`, `refund_amount`, **`net_contribution_margin`** |
| Delivery | `prep_minutes`, `transit_minutes`, `delivery_minutes`, `is_late`, `delay_cause` (kitchen / delivery) |
| Quality flags | `is_delivered`, `has_contract_match`, `has_shift_match` |

Commission uses a **point-in-time join**: the contract in force on the Lisbon-local order date, not today's rate.

**Tests:** 35 dbt tests (uniqueness, not-null, relationships, accepted values, ranges, non-overlapping contracts, totals reconciling, refunds ≤ order total). Latest build: **41 PASS, 0 WARN, 0 ERROR**.

## 10. Insights and recommendations

Data: October 2026 · 15,500 orders · 12,402 delivered.

| # | Finding | Evidence |
|---|---|---|
| 1 | **CDEBite is profitable on average, but 1 in 7 delivered orders loses money** | Avg net contribution margin **+€9.34**/order (~€116k for the month); **1,894 orders (15.3%)** below zero |
| 2 | **Losses come from small baskets combined with promos** | Loss-making orders: avg basket **€36.51** vs **€81.44**; **54%** used a promo vs **23%** of profitable orders |
| 3 | **A refund turns an order loss-making** | Essentially all ~336 refunded orders are loss-making; no profitable order was refunded. ~€13.6k refunded, spread evenly across 4 reasons |
| 4 | **City is not the lever** | All four cities within €1 margin (€8.77–€9.70) and one point of loss rate (14.8–15.7%) |
| 5 | **Delivery time doesn't explain "late" complaints** | Median 47 min for late-delivery refunds vs 48 min for all others; 64% of slow orders lose time in transit, 36% in the kitchen |
| 6 | **Some numbers can't be trusted yet** | 2,000 orders (13%) stuck in a non-final status; 81% of pickups fall outside any recorded courier shift |

Margin per delivered order (average):

| Component | € |
|---|---|
| Commission | +14.90 |
| Delivery fee | +3.49 |
| Discount (CDEBite-funded) | −1.68 |
| Courier cost | −6.27 |
| Refunds | −1.10 |
| **Net contribution margin** | **+9.34** |

**Recommendations**
1. **Raise the promo minimum order from €12 to ~€30–35.** Losses cluster in small promo baskets; the impact can be modelled on October's data before rollout.
2. **Treat refund prevention as profit protection.** Every refund wipes out an order's margin, so even small reductions recover margin directly.
3. **Capture the promised ETA per order** so lateness can be measured the way customers experience it.
4. **Fix courier shift recording and resolve stuck orders** before using courier efficiency or completion rates for decisions.

**Sensitivity:** margin assumes CDEBite funds 100% of discounts. If restaurants funded half, margin rises by ~€0.84 to ~€10.18/order; the conclusions don't change.

## 11. Limitations and next steps
- Runs on a local Airflow for the demo. For production: MWAA, or EC2 provisioned by Terraform; the image is unchanged.
- A storage integration and external stage would replace the PUT step if IAM role creation were available.
- Marts are full-refresh tables; incremental models (filtering on `_copied_at`) would be the next step as volume grows.
- Next models: `dim_restaurants`, `dim_couriers`, `dim_users`, `dim_date`, `fct_courier_shifts` (idle time, coverage gaps) and `fct_sessions` (promo funnel and retention, the brief's third question).
