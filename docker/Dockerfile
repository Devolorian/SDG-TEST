# Airflow with Cosmos, and dbt in its own virtual environment so the two never fight over dependencies.
FROM apache/airflow:3.4.1-python3.12

RUN pip install --no-cache-dir "apache-airflow==3.4.1" "astronomer-cosmos==1.16.1"
RUN python -m venv /home/airflow/dbt-venv \
 && /home/airflow/dbt-venv/bin/pip install --no-cache-dir "dbt-core==1.12.8" "dbt-snowflake==1.12.6"

ENV DBT_EXECUTABLE=/home/airflow/dbt-venv/bin/dbt \
    SDG_PROJECT_HOME=/opt/sdg \
    PYTHONPATH=/opt/sdg/src
