-- [[ banner ]]
{{ config(materialized='incremental', schema='[[ schema ]]', on_schema_change='append_new_columns', full_refresh=false, tags=[[ tags ]]) }}

{{ automate_dv.[[ macro ]](
[% for k, v in args.items() %]
    [[ k ]]=[[ v ]][[ "," if not loop.last ]]
[% endfor %]
) }}
