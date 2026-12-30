-- [[ banner ]]
{{ config(materialized='incremental', schema='[[ schemas.raw_vault ]]', on_schema_change='append_new_columns', tags=[[ tags ]]) }}

{{ automate_dv.[[ macro ]](
[% for k, v in args.items() %]
    [[ k ]]=[[ v ]][[ "," if not loop.last ]]
[% endfor %]
) }}
