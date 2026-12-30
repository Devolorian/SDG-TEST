{{ config(materialized='table', schema='BUSINESS_VAULT', tags=['sdg_monthly_load', 'business_vault']) }}

{{ point_in_time('sat_part_supplier', 'LK_PART_SUPPLIER') }}
