-- [[ banner ]]
-- Adds the Data Vault hash keys and hash differences.
{{ config(materialized='view', schema='[[ schemas.staging ]]', tags=[[ tags ]]) }}

{%- set hashed_columns = [[ hashed ]] -%}

{{ automate_dv.stage(include_source_columns=true,
                     source_model='base_[[ e.entity ]]',
                     derived_columns=none,
                     hashed_columns=hashed_columns,
                     ranked_columns=none) }}
