-- One row per order line. Customer, supplier and part point to the version in force in the month of the order.
{{ config(materialized='incremental', incremental_strategy='merge', unique_key=['ORDER_KEY', 'LINE_NUMBER'], on_schema_change='fail', pre_hook="{{ delete_lines_not_in(ref('bridge_order_line'), 'ORDER_KEY', 'ORDER_DATE') }}", schema='MART', tags=['sdg_monthly_load', 'mart']) }}

{% call with_audit_columns(['ORDER_KEY', 'LINE_NUMBER'], changed_only=true) %}
WITH {% if is_incremental() %}changed AS (
  {{ changed_orders() }}
),
{% endif %}orders AS (
  SELECT *
  FROM {{ ref('sat_order') }}
  {% if is_incremental() %}WHERE HK_ORDER IN (SELECT HK_ORDER FROM changed){% endif %}
  QUALIFY ROW_NUMBER() OVER (PARTITION BY HK_ORDER ORDER BY EFFECTIVE_FROM DESC, LOAD_DATETIME DESC) = 1
)
SELECT
  k.ORDER_KEY,
  k.LINE_NUMBER,
  {{ version_key('k.CUSTOMER_KEY', 'pc.EFFECTIVE_FROM') }} AS CUSTOMER_SK,
  {{ version_key('k.SUPPLIER_KEY', 'ps.EFFECTIVE_FROM') }} AS SUPPLIER_SK,
  {{ version_key('k.PART_KEY', 'pp.EFFECTIVE_FROM') }} AS PART_SK,
  o.O_ORDERDATE AS ORDER_DATE,
  s.L_SHIPDATE AS SHIP_DATE,
  s.L_COMMITDATE AS COMMIT_DATE,
  s.L_RECEIPTDATE AS RECEIPT_DATE,
  o.O_ORDERSTATUS AS ORDER_STATUS,
  o.O_ORDERPRIORITY AS ORDER_PRIORITY,
  s.L_LINESTATUS AS LINE_STATUS,
  s.L_RETURNFLAG AS RETURN_FLAG,
  s.L_SHIPMODE AS SHIP_MODE,
  s.L_QUANTITY AS QUANTITY,
  b.GROSS_AMOUNT,
  b.DISCOUNT_AMOUNT,
  b.NET_AMOUNT,
  b.TAX_AMOUNT,
  b.TOTAL_AMOUNT,
  s.L_QUANTITY * c.PS_SUPPLYCOST AS SUPPLY_COST_AMOUNT,
  b.IS_LATE,
  b.HAS_DATE_ANOMALY
FROM {{ ref('bridge_order_line') }} k
JOIN {{ ref('bsat_order_line') }} b ON b.LK_ORDER_LINE = k.LK_ORDER_LINE
JOIN {{ ref('sat_order_line') }} s
  ON s.LK_ORDER_LINE = b.LK_ORDER_LINE AND s.EFFECTIVE_FROM = b.EFFECTIVE_FROM AND s.LOAD_DATETIME = b.LOAD_DATETIME
-- Left joins from here on: a missing key leaves an empty column that the tests report, instead of losing the line.
LEFT JOIN orders o ON o.HK_ORDER = k.HK_ORDER
LEFT JOIN {{ ref('pit_customer') }} pc ON pc.HK_CUSTOMER = k.HK_CUSTOMER AND pc.AS_OF_DATE = k.ORDER_MONTH
LEFT JOIN {{ ref('pit_supplier') }} ps ON ps.HK_SUPPLIER = k.HK_SUPPLIER AND ps.AS_OF_DATE = k.ORDER_MONTH
LEFT JOIN {{ ref('pit_part') }} pp ON pp.HK_PART = k.HK_PART AND pp.AS_OF_DATE = k.ORDER_MONTH
LEFT JOIN {{ ref('pit_part_supplier') }} pps ON pps.LK_PART_SUPPLIER = k.LK_PART_SUPPLIER AND pps.AS_OF_DATE = k.ORDER_MONTH
LEFT JOIN {{ ref('sat_part_supplier') }} c
  ON c.LK_PART_SUPPLIER = pps.LK_PART_SUPPLIER AND c.EFFECTIVE_FROM = pps.EFFECTIVE_FROM AND c.LOAD_DATETIME = pps.LOAD_DATETIME
{% if is_incremental() %}WHERE k.HK_ORDER IN (SELECT HK_ORDER FROM changed){% endif %}
{% endcall %}
