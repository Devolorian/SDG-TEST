-- Business rules for one order line: amounts, lateness and the date anomaly.
-- Amounts are not rounded: the source rounds once per order, so rounding each line would miss its totals by a cent.
{{ config(materialized='incremental', incremental_strategy='merge', unique_key=['HK_ORDER', 'LINE_NUMBER'], on_schema_change='fail', schema='BUSINESS_VAULT', tags=['sdg_monthly_load', 'business_vault']) }}

WITH lines AS (
  -- A corrected file can move a line to another part or supplier, which is a new link row: the last one delivered counts.
  SELECT l.HK_ORDER, l.HK_PART, l.HK_SUPPLIER, l.LINE_NUMBER, s.*
  FROM {{ ref('link_order_line') }} l
  JOIN {{ ref('sat_order_line') }} s ON s.LK_ORDER_LINE = l.LK_ORDER_LINE
  {% if is_incremental() %}WHERE s.EFFECTIVE_FROM >= {{ month_start() }}  -- a row of this month always counts, so older versions are not read{% endif %}
  QUALIFY ROW_NUMBER() OVER (PARTITION BY l.HK_ORDER, l.LINE_NUMBER ORDER BY s.EFFECTIVE_FROM DESC, s.LOAD_DATETIME DESC) = 1
)
SELECT
  LK_ORDER_LINE,
  HK_ORDER,
  HK_PART,
  HK_SUPPLIER,
  LINE_NUMBER,
  L_EXTENDEDPRICE AS GROSS_AMOUNT,
  L_EXTENDEDPRICE * L_DISCOUNT AS DISCOUNT_AMOUNT,
  L_EXTENDEDPRICE * (1 - L_DISCOUNT) AS NET_AMOUNT,
  L_EXTENDEDPRICE * (1 - L_DISCOUNT) * L_TAX AS TAX_AMOUNT,
  L_EXTENDEDPRICE * (1 - L_DISCOUNT) * (1 + L_TAX) AS TOTAL_AMOUNT,
  L_RECEIPTDATE > L_COMMITDATE AS IS_LATE,
  L_RECEIPTDATE < L_SHIPDATE AS HAS_DATE_ANOMALY,
  EFFECTIVE_FROM,
  LOAD_DATETIME
FROM lines
