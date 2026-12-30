-- Stock of each part at each supplier, one row per month. Quantities add up across parts and suppliers, not across months.
{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='SNAPSHOT_DATE', on_schema_change='fail', schema='MART', tags=['sdg_monthly_load', 'mart']) }}

{% call with_audit_columns(['SNAPSHOT_DATE', 'PART_SK', 'SUPPLIER_SK']) %}
SELECT
  m.AS_OF_DATE AS SNAPSHOT_DATE,
  {{ version_key('hp.PART_KEY', 'pp.EFFECTIVE_FROM') }} AS PART_SK,
  {{ version_key('hs.SUPPLIER_KEY', 'ps.EFFECTIVE_FROM') }} AS SUPPLIER_SK,
  s.PS_AVAILQTY AS AVAILABLE_QUANTITY,
  s.PS_SUPPLYCOST AS UNIT_SUPPLY_COST,
  s.PS_AVAILQTY * s.PS_SUPPLYCOST AS STOCK_VALUE
FROM {{ ref('pit_part_supplier') }} m
JOIN {{ ref('sat_part_supplier') }} s
  ON s.LK_PART_SUPPLIER = m.LK_PART_SUPPLIER AND s.EFFECTIVE_FROM = m.EFFECTIVE_FROM AND s.LOAD_DATETIME = m.LOAD_DATETIME
JOIN {{ ref('link_part_supplier') }} l ON l.LK_PART_SUPPLIER = m.LK_PART_SUPPLIER
JOIN {{ ref('hub_part') }} hp ON hp.HK_PART = l.HK_PART
JOIN {{ ref('hub_supplier') }} hs ON hs.HK_SUPPLIER = l.HK_SUPPLIER
LEFT JOIN {{ ref('pit_part') }} pp ON pp.HK_PART = l.HK_PART AND pp.AS_OF_DATE = m.AS_OF_DATE
LEFT JOIN {{ ref('pit_supplier') }} ps ON ps.HK_SUPPLIER = l.HK_SUPPLIER AND ps.AS_OF_DATE = m.AS_OF_DATE
WHERE TRUE {{ only_this_month('m.AS_OF_DATE') }}
{% endcall %}
