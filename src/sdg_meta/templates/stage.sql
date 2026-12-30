-- [[ banner ]]
-- Adds the Data Vault hash keys and hash differences. A table, so that each hash is calculated once and not in every hub, link and satellite. Transient, because it holds one period and every load replaces it.
{{ config(materialized='table', transient=true, schema='[[ schemas.staging ]]', tags=[[ tags ]]) }}

{%- set hashed_columns = [[ hashed ]] -%}

{{ automate_dv.stage(include_source_columns=true,
                     source_model='base_[[ e.entity ]]',
                     derived_columns=none,
                     hashed_columns=hashed_columns,
                     ranked_columns=none) }}
