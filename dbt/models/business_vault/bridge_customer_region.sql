{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='AS_OF_DATE', on_schema_change='fail') }}

{{ bridge_to_region('customer', 'C_NATIONKEY') }}
