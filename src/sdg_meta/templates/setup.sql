-- [[ banner ]]
-- Objects shared by all entities. Safe to run again.
[% for s in ("raw", "staging", "raw_vault", "control") -%]
CREATE SCHEMA IF NOT EXISTS [[ db ]].[[ schemas[s] ]];
[% endfor %]
[% if landing.mode == "local" -%]
CREATE STAGE IF NOT EXISTS [[ stage ]];
[% else -%]
CREATE STAGE IF NOT EXISTS [[ stage ]]
  URL = [[ (landing.root ~ "/") | q ]]
  STORAGE_INTEGRATION = [[ landing.storage_integration ]];
[% endif %]
[% for name, f in formats.items() -%]
CREATE OR REPLACE FILE FORMAT [[ db ]].[[ schemas.raw ]].[[ name | upper ]]
  TYPE = CSV
  SKIP_HEADER = 1
  FIELD_DELIMITER = [[ f.delimiter | q ]]
  FIELD_OPTIONALLY_ENCLOSED_BY = [[ f.quote | q ]]
  ESCAPE_UNENCLOSED_FIELD = NONE
  ENCODING = [[ f.encoding | q ]];
[% endfor %]
CREATE TABLE IF NOT EXISTS [[ control ]].PIPELINE_RUN (
  PIPELINE VARCHAR, RUN_ID VARCHAR, PERIOD VARCHAR, STATUS VARCHAR,
  STARTED_AT TIMESTAMP_NTZ, UPDATED_AT TIMESTAMP_NTZ
);
CREATE TABLE IF NOT EXISTS [[ control ]].LOAD_LOG (
  PIPELINE VARCHAR, RUN_ID VARCHAR, ENTITY VARCHAR, PERIOD VARCHAR, LOAD_TYPE VARCHAR,
  SOURCE_FILE VARCHAR, ROWS_LOADED NUMBER(38, 0), LOADED_AT TIMESTAMP_NTZ
);
CREATE TABLE IF NOT EXISTS [[ control ]].CHECK_RESULT (
  PIPELINE VARCHAR, RUN_ID VARCHAR, ENTITY VARCHAR, PERIOD VARCHAR, CHECK_NAME VARCHAR,
  SEVERITY VARCHAR, FAILED_ROWS NUMBER(38, 0), CHECKED_AT TIMESTAMP_NTZ
);
