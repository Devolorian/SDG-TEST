-- Account objects the project needs before the first run. Run once in Snowsight as ACCOUNTADMIN.
-- Names match the "dev" environment in metadata/platform.yml.
-- Next: bash scripts/prepare.sh ORGANIZATION-ACCOUNT, then run the secrets/snowflake_user.sql it writes.
-- Schemas, stage, file format and tables are created by the pipeline itself (generated/sql/*/setup.sql).
USE ROLE ACCOUNTADMIN;

CREATE WAREHOUSE IF NOT EXISTS SDG_MCP_WH
  WAREHOUSE_SIZE = XSMALL AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE;

CREATE ROLE IF NOT EXISTS SDG_MCP_ROLE;
GRANT ROLE SDG_MCP_ROLE TO ROLE SYSADMIN;

-- The role owns this one database and has no other rights in the account.
CREATE DATABASE IF NOT EXISTS SDG_DEV;
GRANT OWNERSHIP ON DATABASE SDG_DEV TO ROLE SDG_MCP_ROLE COPY CURRENT GRANTS;
GRANT USAGE ON WAREHOUSE SDG_MCP_WH TO ROLE SDG_MCP_ROLE;
