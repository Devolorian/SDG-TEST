-- Every month from the first delivery to the one being loaded. The months come from the calendar, not from changed rows,
-- so a month in which nothing changed still gets its snapshot.
{{ config(materialized='table', schema='BUSINESS_VAULT', tags=['sdg_monthly_load', 'business_vault']) }}

WITH RECURSIVE months AS (
  SELECT MIN(EFFECTIVE_FROM) AS AS_OF_DATE FROM {{ ref('sat_order') }}
  UNION ALL
  SELECT DATEADD(MONTH, 1, AS_OF_DATE)::DATE FROM months
  WHERE AS_OF_DATE < TO_DATE('{{ load_period() }}01', 'YYYYMMDD')
)
SELECT AS_OF_DATE FROM months
