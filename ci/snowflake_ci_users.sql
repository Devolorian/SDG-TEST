-- Users that GitHub Actions deploys with. No password and no key: Snowflake trusts the short-lived token
-- that GitHub issues to a job (workload identity federation). Run once in Snowsight. Steps: docs/ci-cd.md
--
-- Replace before running, and do not commit the result:
--   <SUBJECT>  the line "GitHub subject: ..." in the log of the first Deploy run, without the final dev or prod.
--              For a repository created after 15 July 2026 it contains ids:
--              repo:OWNER@ID/REPOSITORY@ID:environment:
--   <ACCOUNT>  ORGANIZATION-ACCOUNT in lower case, the same account as in the GitHub secret SNOWFLAKE_ACCOUNT
USE ROLE ACCOUNTADMIN;

CREATE USER IF NOT EXISTS SDG_CI_DEV
  TYPE = SERVICE
  WORKLOAD_IDENTITY = (
    TYPE = OIDC
    ISSUER = 'https://token.actions.githubusercontent.com'
    SUBJECT = '<SUBJECT>dev'
    OIDC_AUDIENCE_LIST = ('https://<ACCOUNT>.snowflakecomputing.com')
  )
  DEFAULT_SECONDARY_ROLES = ()
  COMMENT = 'GitHub Actions, dev';
GRANT ROLE SDG_MCP_ROLE TO USER SDG_CI_DEV;

-- prod: run when SDG_PROD, the roles SDG_LOADER and SDG_TRANSFORMER and their warehouses exist.
-- Each GitHub environment has its own subject, so a dev job cannot sign in as the prod user.
/*
CREATE USER IF NOT EXISTS SDG_CI_PROD
  TYPE = SERVICE
  WORKLOAD_IDENTITY = (
    TYPE = OIDC
    ISSUER = 'https://token.actions.githubusercontent.com'
    SUBJECT = '<SUBJECT>prod'
    OIDC_AUDIENCE_LIST = ('https://<ACCOUNT>.snowflakecomputing.com')
  )
  DEFAULT_SECONDARY_ROLES = ()
  COMMENT = 'GitHub Actions, prod';
GRANT ROLE SDG_LOADER TO USER SDG_CI_PROD;
GRANT ROLE SDG_TRANSFORMER TO USER SDG_CI_PROD;
*/
