#!/usr/bin/env bash
# Loads the DAGs of a package on the Airflow version of Amazon MWAA, which is older than the local one in docker/Dockerfile.
#   bash ci/check_mwaa_version.sh <package.tar.gz>
set -euo pipefail
airflow=3.3.1
package=${1:?package file}
cosmos=$(grep -oE 'astronomer-cosmos==[0-9.]+' "$(dirname "$0")/../docker/Dockerfile")

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
tar -xzf "$package" -C "$work"
chmod -R a+rX "$work"
docker run --rm --network "${CI_DOCKER_NETWORK:-bridge}" -v "$work:/opt/sdg:ro" \
  -e SDG_PROJECT_HOME=/opt/sdg -e PYTHONPATH=/opt/sdg/src -e PYTHONDONTWRITEBYTECODE=1 \
  "apache/airflow:$airflow-python3.12" bash -c "
    set -euo pipefail
    pip install --quiet --no-cache-dir 'apache-airflow==$airflow' '$cosmos'
    airflow db migrate > /dev/null
    for dag in /opt/sdg/generated/dags/*.py; do python \"\$dag\"; echo \"Loads on Airflow $airflow: \$(basename \"\$dag\")\"; done"
