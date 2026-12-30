-- Personal data of customers, one row per version. Join to DIM_CUSTOMER on CUSTOMER_KEY; the two have their own versions.
-- Kept outside MART, so a role that reads the mart does not see it. Rebuilt from the vault: rows erased there disappear here.
{{ config(materialized='table', schema='PERSONAL_DATA', tags=['sdg_monthly_load', 'mart']) }}

{% call with_audit_columns(['CUSTOMER_KEY', 'VALID_FROM']) %}
WITH versions AS (
  -- A corrected file for the same month adds a second row for that month: the last one loaded counts.
  SELECT *
  FROM {{ ref('sat_customer_personal') }}
  QUALIFY ROW_NUMBER() OVER (PARTITION BY HK_CUSTOMER, EFFECTIVE_FROM ORDER BY LOAD_DATETIME DESC) = 1
)
SELECT
  h.CUSTOMER_KEY,
  v.C_NAME AS CUSTOMER_NAME,
  v.C_ADDRESS AS ADDRESS,
  v.C_PHONE AS PHONE,
  v.C_COMMENT AS CUSTOMER_COMMENT,
  v.EFFECTIVE_FROM AS VALID_FROM,
  COALESCE(
    DATEADD(DAY, -1, LEAD(v.EFFECTIVE_FROM) OVER (PARTITION BY v.HK_CUSTOMER ORDER BY v.EFFECTIVE_FROM)),
    TO_DATE('9999-12-31')
  )::DATE AS VALID_TO,
  LEAD(v.EFFECTIVE_FROM) OVER (PARTITION BY v.HK_CUSTOMER ORDER BY v.EFFECTIVE_FROM) IS NULL AS IS_CURRENT
FROM versions v
JOIN {{ ref('hub_customer') }} h ON h.HK_CUSTOMER = v.HK_CUSTOMER
{% endcall %}
