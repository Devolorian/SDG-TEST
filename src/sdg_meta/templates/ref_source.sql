-- [[ banner ]]
{{ config(materialized='table', schema='[[ schemas.raw_vault ]]', tags=[[ tags ]]) }}

[% for s in sources %]
SELECT [[ s.key | q ]] AS SOURCE_KEY, [[ s.system | q ]] AS SOURCE_SYSTEM, [[ s.description | q ]] AS DESCRIPTION, [[ s.raw_schema | q ]] AS RAW_SCHEMA
[[ "UNION ALL\n" if not loop.last ]]
[%- endfor %]
