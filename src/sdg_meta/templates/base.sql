-- [[ banner ]]
-- One period, typed. Casting before hashing keeps 2091.20 and 2091.2 equal.
-- LOAD_DATETIME is one time for the whole run, set when all files had passed their checks. Files load in parallel, so with
-- the time of each file the RECORD_SOURCE of a hub would depend on which file came first. Without it, the file's time is used.
{{ config(materialized='view', schema='[[ schemas.staging ]]', tags=[[ tags ]]) }}

SELECT
[% for c in e.columns %]  [[ c.name | upper | cast(c.type) ]] AS [[ c.name | upper ]],
[% endfor -%]
[% for name, col in key_columns.items() %]  [[ col.name | upper | cast(col.type) ]] AS [[ name | upper ]],
[% endfor %]  '[[ source_key ]]' AS SOURCE_KEY,
  '[[ record_source ]]' AS RECORD_SOURCE,
  COALESCE((
    SELECT MAX(run.LOADED_AT) FROM {{ source('[[ schemas.control | lower ]]', 'PIPELINE_RUN') }} run
    WHERE run.PIPELINE = '[[ e.pipeline ]]' AND run.RUN_ID = _RUN_ID
  ), _LOADED_AT) AS LOAD_DATETIME,
  TO_DATE(_PERIOD || '01', 'YYYYMMDD') AS EFFECTIVE_FROM
FROM {{ source('[[ raw_schema | lower ]]', '[[ e.target.table ]]') }}
WHERE _PERIOD = '{{ load_period() }}'
