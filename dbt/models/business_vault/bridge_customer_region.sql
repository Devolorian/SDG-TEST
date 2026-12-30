{{ config(materialized='table', schema='BUSINESS_VAULT', tags=['sdg_monthly_load', 'business_vault']) }}

{{ bridge_to_region('customer', 'C_NATIONKEY') }}
