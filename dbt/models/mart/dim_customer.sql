-- One row per version of a customer (SCD2). A version is valid from the first day of the month that delivered it.
-- Country and region show their latest names; the customer's own move to another country is a new version.
-- Name, address, phone and comment are personal data: see DIM_CUSTOMER_PERSONAL.
{{ config(materialized='table', schema='MART', tags=['sdg_monthly_load', 'mart']) }}

{% call with_audit_columns(['CUSTOMER_SK']) %}
WITH versions AS (
  -- A corrected file for the same month adds a second row for that month: the last one loaded counts.
  SELECT *
  FROM {{ ref('sat_customer') }}
  QUALIFY ROW_NUMBER() OVER (PARTITION BY HK_CUSTOMER, EFFECTIVE_FROM ORDER BY LOAD_DATETIME DESC) = 1
)
SELECT
  {{ version_key('h.CUSTOMER_KEY', 'v.EFFECTIVE_FROM') }} AS CUSTOMER_SK,
  h.CUSTOMER_KEY,
  v.C_ACCTBAL AS ACCOUNT_BALANCE,
  v.C_MKTSEGMENT AS MARKET_SEGMENT,
  n.COUNTRY,
  n.REGION,
  v.EFFECTIVE_FROM AS VALID_FROM,
  COALESCE(
    DATEADD(DAY, -1, LEAD(v.EFFECTIVE_FROM) OVER (PARTITION BY v.HK_CUSTOMER ORDER BY v.EFFECTIVE_FROM)),
    TO_DATE('9999-12-31')
  )::DATE AS VALID_TO,
  LEAD(v.EFFECTIVE_FROM) OVER (PARTITION BY v.HK_CUSTOMER ORDER BY v.EFFECTIVE_FROM) IS NULL AS IS_CURRENT
FROM versions v
JOIN {{ ref('hub_customer') }} h ON h.HK_CUSTOMER = v.HK_CUSTOMER
LEFT JOIN {{ ref('bridge_customer_region') }} b ON b.HK_CUSTOMER = v.HK_CUSTOMER AND b.AS_OF_DATE = v.EFFECTIVE_FROM
LEFT JOIN {{ ref('nation_current') }} n ON n.HK_NATION = b.HK_NATION
{% endcall %}
