-- Countries with their region, latest names. Both the customer and the supplier dimension use it.
{{ config(materialized='view', schema='BUSINESS_VAULT', tags=['sdg_monthly_load', 'business_vault']) }}

WITH nation AS (
  SELECT h.HK_NATION, h.NATION_KEY, s.N_NAME, s.N_REGIONKEY
  FROM {{ ref('hub_nation') }} h
  JOIN {{ ref('sat_nation') }} s ON s.HK_NATION = h.HK_NATION
  QUALIFY ROW_NUMBER() OVER (PARTITION BY h.HK_NATION ORDER BY s.EFFECTIVE_FROM DESC, s.LOAD_DATETIME DESC) = 1
),
region AS (
  SELECT h.REGION_KEY, s.R_NAME
  FROM {{ ref('hub_region') }} h
  JOIN {{ ref('sat_region') }} s ON s.HK_REGION = h.HK_REGION
  QUALIFY ROW_NUMBER() OVER (PARTITION BY h.HK_REGION ORDER BY s.EFFECTIVE_FROM DESC, s.LOAD_DATETIME DESC) = 1
)
SELECT n.HK_NATION, n.NATION_KEY, n.N_NAME AS COUNTRY, r.R_NAME AS REGION
FROM nation n
LEFT JOIN region r ON r.REGION_KEY = n.N_REGIONKEY
