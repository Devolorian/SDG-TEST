#!/usr/bin/env bash
# Builds the package that is deployed to one environment. Stops if dbt or Airflow cannot load it.
#   bash ci/build_package.sh dev|prod <output folder>
# Works in a temporary copy of the files Git knows, so the working folder and a running local Airflow stay as they are.
set -euo pipefail
env=${1:?environment: dev or prod}
mkdir -p "${2:?output folder}"
out=$(cd "$2" && pwd)
cd "$(dirname "$0")/.."
version=$(git describe --tags --exact-match 2>/dev/null || git rev-parse --short=12 HEAD)

work=$(mktemp -d)
export COMPOSE_PROJECT_NAME="sdg-package-$env"
cleanup() {
  (cd "$work" && [ -f .env ] && docker compose down --volumes) || true
  rm -rf "$work"
}
trap cleanup EXIT
git ls-files -z | tar --null -T - -cf - | tar -xf - -C "$work"
cd "$work"

sdg-meta build --env "$env"
# The same first step as "docker compose up": dbt packages, dbt manifest, import of every DAG. Nothing connects to Snowflake.
bash scripts/prepare.sh package-build > /dev/null
docker compose run --build --rm airflow-init

echo "$version" > VERSION
# A list of what goes in, so .env and secrets/ cannot get there by accident.
tar -czf "$out/sdg-$env-$version.tar.gz" \
  --exclude=__pycache__ --exclude='*.egg-info' --exclude=dbt/logs --exclude=dbt/target/partial_parse.msgpack \
  VERSION ci docker generated metadata src dbt
echo "Package: $out/sdg-$env-$version.tar.gz"
