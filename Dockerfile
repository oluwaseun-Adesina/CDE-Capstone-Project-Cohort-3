ARG AIRFLOW_VERSION=3.4.1
ARG PYTHON_VERSION=3.12
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

ARG AIRFLOW_VERSION
ARG PYTHON_VERSION

USER airflow

# 1. Airflow-side Python deps, pinned by Airflow's constraints so nothing upgrades Airflow itself.
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

# 2. dbt in its own virtualenv (its dependencies conflict with Airflow's).
COPY requirements-dbt.txt /tmp/requirements-dbt.txt
RUN python -m venv /home/airflow/dbt_venv \
 && /home/airflow/dbt_venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt

# 3. Project code. Nothing secret is copied: secrets/ and .env are in .dockerignore.
COPY --chown=airflow:root include/ /opt/airflow/include/
COPY --chown=airflow:root dags/ /opt/airflow/dags/
COPY --chown=airflow:root dbt/ /opt/airflow/dbt/

ENV PYTHONPATH=/opt/airflow/include \
    DBT_PROJECT_DIR=/opt/airflow/dbt/cdebite \
    DBT_EXECUTABLE=/home/airflow/dbt_venv/bin/dbt \
    DO_NOT_TRACK=1

# 4. Pre-build the dbt manifest so the dbt DAG parses in under a second.
#    parse needs a profile but never connects, so placeholder values are fine.
RUN cd /opt/airflow/dbt/cdebite \
 && SNOWFLAKE_ACCOUNT=build SNOWFLAKE_USER=build SNOWFLAKE_PRIVATE_KEY_PATH=/dev/null \
    /home/airflow/dbt_venv/bin/dbt deps --profiles-dir . \
 && SNOWFLAKE_ACCOUNT=build SNOWFLAKE_USER=build SNOWFLAKE_PRIVATE_KEY_PATH=/dev/null \
    /home/airflow/dbt_venv/bin/dbt parse --profiles-dir .
