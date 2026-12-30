#!/usr/bin/env bash
# Runs before Airflow starts, on every "docker compose up": database schema, dbt packages, dbt manifest.
set -euo pipefail

airflow db migrate

cd "$SDG_PROJECT_HOME/dbt"
# Download packages only when packages.yml has changed, so later starts work offline.
stamp=dbt_packages/.packages.yml
if [ ! -f package-lock.yml ] || ! cmp -s packages.yml "$stamp"; then
  "$DBT_EXECUTABLE" deps
  cp packages.yml "$stamp"
fi
# The DAG is built from this manifest. Parsing does not connect to Snowflake.
"$DBT_EXECUTABLE" parse --profiles-dir "$SDG_PROJECT_HOME/generated/dbt"

# Stop here with the error if a DAG file does not load, instead of showing an empty list of DAGs.
for dag in "$AIRFLOW__CORE__DAGS_FOLDER"/*.py; do
  python "$dag"
  echo "Loads without errors: $(basename "$dag")"
done
