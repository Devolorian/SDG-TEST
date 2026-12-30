-- One row per version of a supplier (SCD2). A version is valid from the first day of the month that delivered it.
-- Country and region show their latest names; the supplier's own move to another country is a new version.
{{ config(materialized='table', schema='MART', tags=['sdg_monthly_load', 'mart']) }}

{% call with_audit_columns(['SUPPLIER_SK']) %}
WITH versions AS (
  -- A corrected file for the same month adds a second row for that month: the last one loaded counts.
  SELECT *
  FROM {{ ref('sat_supplier') }}
  QUALIFY ROW_NUMBER() OVER (PARTITION BY HK_SUPPLIER, EFFECTIVE_FROM ORDER BY LOAD_DATETIME DESC) = 1
)
SELECT
  {{ version_key('h.SUPPLIER_KEY', 'v.EFFECTIVE_FROM') }} AS SUPPLIER_SK,
  h.SUPPLIER_KEY,
  v.S_NAME AS SUPPLIER_NAME,
  v.S_ADDRESS AS ADDRESS,
  v.S_PHONE AS PHONE,
  v.S_ACCTBAL AS ACCOUNT_BALANCE,
  v.S_COMMENT AS SUPPLIER_COMMENT,
  n.COUNTRY,
  n.REGION,
  v.EFFECTIVE_FROM AS VALID_FROM,
  COALESCE(
    DATEADD(DAY, -1, LEAD(v.EFFECTIVE_FROM) OVER (PARTITION BY v.HK_SUPPLIER ORDER BY v.EFFECTIVE_FROM)),
    TO_DATE('9999-12-31')
  )::DATE AS VALID_TO,
  LEAD(v.EFFECTIVE_FROM) OVER (PARTITION BY v.HK_SUPPLIER ORDER BY v.EFFECTIVE_FROM) IS NULL AS IS_CURRENT
FROM versions v
JOIN {{ ref('hub_supplier') }} h ON h.HK_SUPPLIER = v.HK_SUPPLIER
LEFT JOIN {{ ref('bridge_supplier_region') }} b ON b.HK_SUPPLIER = v.HK_SUPPLIER AND b.AS_OF_DATE = v.EFFECTIVE_FROM
LEFT JOIN {{ ref('nation_current') }} n ON n.HK_NATION = b.HK_NATION
{% endcall %}
