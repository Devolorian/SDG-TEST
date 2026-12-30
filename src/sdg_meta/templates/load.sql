-- [[ banner ]]
-- RAW keeps every value as text; types are applied in [[ schemas.staging ]].
CREATE TABLE IF NOT EXISTS [[ table ]] (
  _PERIOD VARCHAR, _SOURCE_FILE VARCHAR, _ROW_NUMBER NUMBER(38, 0), _LOADED_AT TIMESTAMP_NTZ, _RUN_ID VARCHAR,
[% for c in e.columns %]  [[ c.name | upper ]] VARCHAR[[ "," if not loop.last ]]
[% endfor %]);
-- Columns added to the metadata later reach a table that already exists.
[% for c in e.columns -%]
ALTER TABLE [[ table ]] ADD COLUMN IF NOT EXISTS [[ c.name | upper ]] VARCHAR;
[% endfor %]
COMMENT ON TABLE [[ table ]] IS [[ (e.description ~ ". Text values as delivered, one set of rows per period") | q ]];
[% for c in e.columns if c.get("personal") -%]
COMMENT ON COLUMN [[ table ]].[[ c.name | upper ]] IS 'Personal data';
[% endfor %]
-- Replacing the whole period makes a repeated run safe.
BEGIN;
DELETE FROM [[ table ]] WHERE _PERIOD = '[[ period ]]';
COPY INTO [[ table ]] (
  _PERIOD, _SOURCE_FILE, _ROW_NUMBER, _LOADED_AT, _RUN_ID,
  [[ e.columns | map(attribute="name") | map("upper") | join(", ") ]]
)
FROM (
  SELECT '[[ period ]]', METADATA$FILENAME, METADATA$FILE_ROW_NUMBER, SYSDATE(), '[[ run_id ]]',
    [[ positions ]]
  FROM @[[ stage ]]/[[ file ]] t
)
FILE_FORMAT = (FORMAT_NAME = '[[ db ]].[[ raw_schema ]].[[ e.source.format | upper ]]')
ON_ERROR = ABORT_STATEMENT
FORCE = TRUE;
DELETE FROM [[ control ]].LOAD_LOG
WHERE PIPELINE = '[[ pipeline.pipeline ]]' AND RUN_ID = '[[ run_id ]]' AND ENTITY = '[[ e.entity ]]';
INSERT INTO [[ control ]].LOAD_LOG (PIPELINE, RUN_ID, ENTITY, PERIOD, LOAD_TYPE, SOURCE_FILE, ROWS_LOADED, LOADED_AT)
SELECT '[[ pipeline.pipeline ]]', '[[ run_id ]]', '[[ e.entity ]]', '[[ period ]]', '[[ e.load.type ]]', '[[ file ]]',
       COUNT(*), SYSDATE()
FROM [[ table ]] WHERE _PERIOD = '[[ period ]]';
COMMIT;
