{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='AS_OF_DATE', on_schema_change='fail', schema='BUSINESS_VAULT', tags=['sdg_monthly_load', 'business_vault']) }}

{{ point_in_time('sat_part_supplier', 'LK_PART_SUPPLIER') }}
