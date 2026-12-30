-- [[ banner ]]
-- Objects shared by all entities. Safe to run again.
[% for system, schema in raw_schemas.items() -%]
CREATE SCHEMA IF NOT EXISTS [[ db ]].[[ schema ]];
COMMENT ON SCHEMA [[ db ]].[[ schema ]] IS [[ ("Source files of " ~ system ~ " as delivered, all values as text") | q ]];
[% endfor %]
[% for s, text in (
  ("staging", "Typed values and Data Vault hashes of the period being loaded"),
  ("raw_vault", "Data Vault 2.0: hubs, links and satellites with full history"),
  ("business_vault", "Data Vault helpers and business rules built from the Raw Vault"),
  ("personal", "Personal data of customers, kept apart so that access and erasure are handled separately"),
  ("mart", "Dimensional model for analytics"),
  ("control", "Pipeline runs, load log and check results"),
) -%]
CREATE SCHEMA IF NOT EXISTS [[ db ]].[[ schemas[s] ]];
COMMENT ON SCHEMA [[ db ]].[[ schemas[s] ]] IS [[ text | q ]];
[% endfor %]
-- Each source system has its own stage and file formats next to its tables.
[% for schema in raw_schemas.values() %]
[% if landing.mode == "local" -%]
CREATE STAGE IF NOT EXISTS [[ db ]].[[ schema ]].[[ landing.stage ]];
[% else -%]
CREATE STAGE IF NOT EXISTS [[ db ]].[[ schema ]].[[ landing.stage ]]
  URL = [[ (landing.root ~ "/") | q ]]
  STORAGE_INTEGRATION = [[ landing.storage_integration ]];
[% endif %]
[% for name, f in formats.items() -%]
CREATE OR REPLACE FILE FORMAT [[ db ]].[[ schema ]].[[ name | upper ]]
  TYPE = CSV
  SKIP_HEADER = 1
  FIELD_DELIMITER = [[ f.delimiter | q ]]
  FIELD_OPTIONALLY_ENCLOSED_BY = [[ f.quote | q ]]
  ESCAPE_UNENCLOSED_FIELD = NONE
  ENCODING = [[ f.encoding | q ]];
[% endfor %]
[% endfor %]
CREATE TABLE IF NOT EXISTS [[ control ]].PIPELINE_RUN (
  PIPELINE VARCHAR, RUN_ID VARCHAR, PERIOD VARCHAR, STATUS VARCHAR,
  STARTED_AT TIMESTAMP_NTZ, UPDATED_AT TIMESTAMP_NTZ, LOADED_AT TIMESTAMP_NTZ
);
-- For a table made before this column
ALTER TABLE [[ control ]].PIPELINE_RUN ADD COLUMN IF NOT EXISTS LOADED_AT TIMESTAMP_NTZ;
CREATE TABLE IF NOT EXISTS [[ control ]].LOAD_LOG (
  PIPELINE VARCHAR, RUN_ID VARCHAR, ENTITY VARCHAR, PERIOD VARCHAR, LOAD_TYPE VARCHAR,
  SOURCE_FILE VARCHAR, ROWS_LOADED NUMBER(38, 0), LOADED_AT TIMESTAMP_NTZ
);
CREATE TABLE IF NOT EXISTS [[ control ]].CHECK_RESULT (
  PIPELINE VARCHAR, RUN_ID VARCHAR, ENTITY VARCHAR, PERIOD VARCHAR, CHECK_NAME VARCHAR,
  SEVERITY VARCHAR, FAILED_ROWS NUMBER(38, 0), CHECKED_AT TIMESTAMP_NTZ
);
COMMENT ON TABLE [[ control ]].PIPELINE_RUN IS 'One row per pipeline run: period, status (RUNNING, LOADED, SUCCESS or FAILED), start and last update (UTC). LOADED_AT: all files passed and the vault load began; empty if the run failed before that';
COMMENT ON TABLE [[ control ]].LOAD_LOG IS 'One row per file loaded in a run: source file and number of rows in its raw table';
COMMENT ON TABLE [[ control ]].CHECK_RESULT IS 'One row per data check in a run: severity and number of rows that break the rule';
