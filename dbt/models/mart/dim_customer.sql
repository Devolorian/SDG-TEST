-- One row per version of a customer (SCD2). A version is valid from the first day of the month that delivered it.
-- Country and region show their latest names; the customer's own move to another country is a new version.
{{ config(materialized='table', schema='MART', tags=['sdg_monthly_load', 'mart']) }}

WITH versions AS (
  -- A corrected file for the same month adds a second row for that month: the last one loaded counts.
  SELECT *
  FROM {{ ref('sat_customer') }}
  QUALIFY ROW_NUMBER() OVER (PARTITION BY HK_CUSTOMER, EFFECTIVE_FROM ORDER BY LOAD_DATETIME DESC) = 1
),
nation AS (
  SELECT h.NATION_KEY, s.N_NAME, s.N_REGIONKEY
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
SELECT
  MD5(h.CUSTOMER_KEY || '|' || TO_CHAR(v.EFFECTIVE_FROM, 'YYYYMMDD')) AS CUSTOMER_SK,
  h.CUSTOMER_KEY,
  v.C_NAME AS CUSTOMER_NAME,
  v.C_ADDRESS AS ADDRESS,
  v.C_PHONE AS PHONE,
  v.C_ACCTBAL AS ACCOUNT_BALANCE,
  v.C_MKTSEGMENT AS MARKET_SEGMENT,
  v.C_COMMENT AS CUSTOMER_COMMENT,
  n.N_NAME AS COUNTRY,
  r.R_NAME AS REGION,
  v.EFFECTIVE_FROM AS VALID_FROM,
  COALESCE(
    DATEADD(DAY, -1, LEAD(v.EFFECTIVE_FROM) OVER (PARTITION BY v.HK_CUSTOMER ORDER BY v.EFFECTIVE_FROM)),
    TO_DATE('9999-12-31')
  ) AS VALID_TO,
  LEAD(v.EFFECTIVE_FROM) OVER (PARTITION BY v.HK_CUSTOMER ORDER BY v.EFFECTIVE_FROM) IS NULL AS IS_CURRENT
FROM versions v
JOIN {{ ref('hub_customer') }} h ON h.HK_CUSTOMER = v.HK_CUSTOMER
LEFT JOIN nation n ON n.NATION_KEY = v.C_NATIONKEY
LEFT JOIN region r ON r.REGION_KEY = n.N_REGIONKEY
