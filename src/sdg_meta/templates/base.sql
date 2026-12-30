-- [[ banner ]]
-- One period, typed. Casting before hashing keeps 2091.20 and 2091.2 equal.
{{ config(materialized='view', schema='[[ schemas.staging ]]', tags=[[ tags ]]) }}

SELECT
[% for c in e.columns %]  [[ c.name | upper | cast(c.type) ]] AS [[ c.name | upper ]],
[% endfor -%]
[% for name, col in key_columns.items() %]  [[ col.name | upper | cast(col.type) ]] AS [[ name | upper ]],
[% endfor %]  '[[ source_key ]]' AS SOURCE_KEY,
  '[[ record_source ]]' AS RECORD_SOURCE,
  _LOADED_AT AS LOAD_DATETIME,
  TO_DATE(_PERIOD || '01', 'YYYYMMDD') AS EFFECTIVE_FROM
FROM {{ source('[[ raw_schema | lower ]]', '[[ e.target.table ]]') }}
WHERE _PERIOD = '{{ load_period() }}'
