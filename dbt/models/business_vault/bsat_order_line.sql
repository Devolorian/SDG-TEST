-- Business rules for one order line: amounts, lateness and the date anomaly.
-- The month being loaded is deleted first (pre_hook), so a line that a corrected file no longer has does not stay.
-- Amounts are not rounded: the source rounds once per order, so rounding each line would miss its totals by a cent.
{{ config(materialized='incremental', incremental_strategy='merge', unique_key=['HK_ORDER', 'LINE_NUMBER'], on_schema_change='fail', pre_hook="{% if is_incremental() %}DELETE FROM {{ this }} WHERE EFFECTIVE_FROM >= {{ month_start() }}{% endif %}", schema='BUSINESS_VAULT', tags=['sdg_monthly_load', 'business_vault']) }}

WITH lines AS (
  -- A corrected file can drop a line, or move it to another part or supplier, which is a new link row. The old link row stays in
  -- the vault, so the last file of the month decides which one counts. LOAD_DATETIME can't: a line moved back gets no new row.
  SELECT l.HK_ORDER, l.HK_PART, l.HK_SUPPLIER, l.LINE_NUMBER, s.*
  FROM {{ ref('link_order_line') }} l
  JOIN {{ ref('sat_order_line') }} s ON s.LK_ORDER_LINE = l.LK_ORDER_LINE
  JOIN {{ ref('hub_order') }} ho ON ho.HK_ORDER = l.HK_ORDER
  JOIN {{ ref('hub_part') }} hp ON hp.HK_PART = l.HK_PART
  JOIN {{ ref('hub_supplier') }} hs ON hs.HK_SUPPLIER = l.HK_SUPPLIER
  JOIN {{ source('raw_tpch', 'LINEITEM') }} r
    ON TO_DATE(r._PERIOD || '01', 'YYYYMMDD') = s.EFFECTIVE_FROM
    AND {{ raw_key('r.L_ORDERKEY') }} = ho.ORDER_KEY
    AND {{ raw_key('r.L_LINENUMBER') }} = l.LINE_NUMBER
    AND {{ raw_key('r.L_PARTKEY') }} = hp.PART_KEY
    AND {{ raw_key('r.L_SUPPKEY') }} = hs.SUPPLIER_KEY
  {% if is_incremental() %}WHERE r._PERIOD = '{{ load_period() }}' AND s.EFFECTIVE_FROM >= {{ month_start() }}  -- a row of this month always counts, so older versions are not read{% endif %}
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
