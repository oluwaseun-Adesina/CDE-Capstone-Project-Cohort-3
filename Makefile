.PHONY: init up down logs build dbt-parse dbt-build test lint fmt tf-bootstrap tf-plan tf-apply

COMPOSE = docker compose

## First run: folders, AIRFLOW_UID, and generated Airflow keys in .env
init:
	mkdir -p logs secrets
	@test -f .env || cp .env.example .env
	@sed -i "s/^AIRFLOW_UID=.*/AIRFLOW_UID=$$(id -u)/" .env
	@grep -q '^AIRFLOW_FERNET_KEY=.\+' .env || sed -i "s|^AIRFLOW_FERNET_KEY=.*|AIRFLOW_FERNET_KEY=$$(python3 -c 'import base64,os;print(base64.urlsafe_b64encode(os.urandom(32)).decode())')|" .env
	@grep -q '^AIRFLOW_JWT_SECRET=.\+' .env || sed -i "s|^AIRFLOW_JWT_SECRET=.*|AIRFLOW_JWT_SECRET=$$(openssl rand -hex 32)|" .env
	@grep -q '^AIRFLOW_API_SECRET_KEY=.\+' .env || sed -i "s|^AIRFLOW_API_SECRET_KEY=.*|AIRFLOW_API_SECRET_KEY=$$(openssl rand -hex 32)|" .env
	@echo ".env ready - now fill in the AWS, Sheets and Snowflake values."

build:
	$(COMPOSE) build

up:
	$(COMPOSE) up -d --build
	@echo "Airflow UI: http://localhost:8080"

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f airflow-scheduler

## Rebuild target/manifest.json after changing dbt models (keeps DAG parsing fast)
dbt-parse:
	$(COMPOSE) run --rm airflow-cli "cd /opt/airflow/dbt/cdebite && /home/airflow/dbt_venv/bin/dbt deps --profiles-dir . && /home/airflow/dbt_venv/bin/dbt parse --profiles-dir ."

## Run dbt directly (outside Airflow) while developing models
dbt-build:
	$(COMPOSE) run --rm airflow-cli "cd /opt/airflow/dbt/cdebite && /home/airflow/dbt_venv/bin/dbt build --profiles-dir ."

test:
	PYTHONPATH=include pytest -q tests

lint:
	ruff check . && ruff format --check .
	sqlfluff lint dbt/cdebite/models
	terraform -chdir=terraform fmt -check -recursive

fmt:
	ruff check --fix . && ruff format .
	sqlfluff fix dbt/cdebite/models
	terraform -chdir=terraform fmt -recursive

tf-bootstrap:
	terraform -chdir=terraform/bootstrap init && terraform -chdir=terraform/bootstrap apply

tf-plan:
	terraform -chdir=terraform/main init -backend-config=backend.hcl && terraform -chdir=terraform/main plan

tf-apply:
	terraform -chdir=terraform/main apply
