-- One row per version of a part (SCD2). A version is valid from the first day of the month that delivered it.
{{ config(materialized='table', schema='MART', tags=['sdg_monthly_load', 'mart']) }}

{% call with_audit_columns(['PART_SK']) %}
WITH versions AS (
  -- A corrected file for the same month adds a second row for that month: the last one loaded counts.
  SELECT *
  FROM {{ ref('sat_part') }}
  QUALIFY ROW_NUMBER() OVER (PARTITION BY HK_PART, EFFECTIVE_FROM ORDER BY LOAD_DATETIME DESC) = 1
)
SELECT
  {{ version_key('h.PART_KEY', 'v.EFFECTIVE_FROM') }} AS PART_SK,
  h.PART_KEY,
  v.P_NAME AS PART_NAME,
  v.P_MFGR AS MANUFACTURER,
  v.P_BRAND AS BRAND,
  v.P_TYPE AS PART_TYPE,
  v.P_SIZE AS PART_SIZE,
  v.P_CONTAINER AS CONTAINER,
  v.P_RETAILPRICE AS RETAIL_PRICE,
  v.P_COMMENT AS PART_COMMENT,
  v.EFFECTIVE_FROM AS VALID_FROM,
  COALESCE(
    DATEADD(DAY, -1, LEAD(v.EFFECTIVE_FROM) OVER (PARTITION BY v.HK_PART ORDER BY v.EFFECTIVE_FROM)),
    TO_DATE('9999-12-31')
  )::DATE AS VALID_TO,
  LEAD(v.EFFECTIVE_FROM) OVER (PARTITION BY v.HK_PART ORDER BY v.EFFECTIVE_FROM) IS NULL AS IS_CURRENT
FROM versions v
JOIN {{ ref('hub_part') }} h ON h.HK_PART = v.HK_PART
{% endcall %}
