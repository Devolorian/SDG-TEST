#!/usr/bin/env bash
# One-time setup on the computer that runs Docker. Safe to run again: it keeps an existing key and .env.
#   bash scripts/prepare.sh ORGANIZATION-ACCOUNT
set -euo pipefail
cd "$(dirname "$0")/.."

account=${1:-}
mkdir -p secrets landing
umask 077

if [ ! -f .env ]; then
  if [ -z "$account" ]; then
    echo "Usage: bash scripts/prepare.sh ORGANIZATION-ACCOUNT   (Snowsight: account menu, View account details)" >&2
    exit 1
  fi
  [ "$(uname)" = Linux ] && uid=$(id -u) || uid=50000
  cat > .env <<ENV
SNOWFLAKE_ACCOUNT=$account
SNOWFLAKE_USER=SDG_PIPELINE
AIRFLOW_FERNET_KEY=$(openssl rand -base64 32 | tr '+/' '-_')
AIRFLOW_JWT_SECRET=$(openssl rand -hex 32)
AIRFLOW_UID=$uid
AIRFLOW_PORT=8080
ENV
  echo "Written: .env"
fi

if [ ! -f secrets/rsa_key.p8 ]; then
  openssl genrsa 2048 2>/dev/null | openssl pkcs8 -topk8 -inform PEM -nocrypt -out secrets/rsa_key.p8
  echo "Written: secrets/rsa_key.p8 (private key, never share it)"
fi
public_key=$(openssl rsa -in secrets/rsa_key.p8 -pubout 2>/dev/null | grep -v -- '-----' | tr -d '\r\n')

cat > secrets/snowflake_user.sql <<SQL
-- Run once in Snowsight. Creates the user that Airflow and dbt sign in with.
-- It has a key instead of a password, and only the role SDG_MCP_ROLE.
USE ROLE ACCOUNTADMIN;
CREATE USER IF NOT EXISTS SDG_PIPELINE
  TYPE = SERVICE
  DEFAULT_ROLE = SDG_MCP_ROLE
  DEFAULT_WAREHOUSE = SDG_MCP_WH
  DEFAULT_SECONDARY_ROLES = ()
  COMMENT = 'Airflow and dbt, SDG assessment';
ALTER USER SDG_PIPELINE SET RSA_PUBLIC_KEY = '$public_key';
GRANT ROLE SDG_MCP_ROLE TO USER SDG_PIPELINE;
SQL
echo "Written: secrets/snowflake_user.sql. Run it in Snowsight, then: docker compose up -d --build"
