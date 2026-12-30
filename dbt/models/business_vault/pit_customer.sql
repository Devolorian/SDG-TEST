{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='AS_OF_DATE', on_schema_change='fail') }}

{{ point_in_time('sat_customer', 'HK_CUSTOMER') }}
