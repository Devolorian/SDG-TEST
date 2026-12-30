-- One row per order line. Customer, supplier and part point to the version in force in the month of the order.
{{ config(materialized='table', schema='MART', tags=['sdg_monthly_load', 'mart']) }}

{% call with_audit_columns(['ORDER_KEY', 'LINE_NUMBER']) %}
WITH orders AS (
  SELECT *, DATE_TRUNC('MONTH', O_ORDERDATE)::DATE AS ORDER_MONTH
  FROM {{ ref('sat_order') }}
  QUALIFY ROW_NUMBER() OVER (PARTITION BY HK_ORDER ORDER BY EFFECTIVE_FROM DESC, LOAD_DATETIME DESC) = 1
)
SELECT
  ho.ORDER_KEY,
  b.LINE_NUMBER,
  {{ version_key('hc.CUSTOMER_KEY', 'pc.EFFECTIVE_FROM') }} AS CUSTOMER_SK,
  {{ version_key('hs.SUPPLIER_KEY', 'ps.EFFECTIVE_FROM') }} AS SUPPLIER_SK,
  {{ version_key('hp.PART_KEY', 'pp.EFFECTIVE_FROM') }} AS PART_SK,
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
FROM {{ ref('bsat_order_line') }} b
JOIN {{ ref('sat_order_line') }} s
  ON s.LK_ORDER_LINE = b.LK_ORDER_LINE AND s.EFFECTIVE_FROM = b.EFFECTIVE_FROM AND s.LOAD_DATETIME = b.LOAD_DATETIME
JOIN {{ ref('hub_order') }} ho ON ho.HK_ORDER = b.HK_ORDER
-- Left joins from here on: a missing key leaves an empty column that the tests report, instead of losing the line.
LEFT JOIN orders o ON o.HK_ORDER = b.HK_ORDER
LEFT JOIN {{ ref('hub_customer') }} hc ON hc.SOURCE_KEY = ho.SOURCE_KEY AND hc.CUSTOMER_KEY = o.O_CUSTKEY
LEFT JOIN {{ ref('pit_customer') }} pc ON pc.HK_CUSTOMER = hc.HK_CUSTOMER AND pc.AS_OF_DATE = o.ORDER_MONTH
LEFT JOIN {{ ref('hub_supplier') }} hs ON hs.HK_SUPPLIER = b.HK_SUPPLIER
LEFT JOIN {{ ref('pit_supplier') }} ps ON ps.HK_SUPPLIER = b.HK_SUPPLIER AND ps.AS_OF_DATE = o.ORDER_MONTH
LEFT JOIN {{ ref('hub_part') }} hp ON hp.HK_PART = b.HK_PART
LEFT JOIN {{ ref('pit_part') }} pp ON pp.HK_PART = b.HK_PART AND pp.AS_OF_DATE = o.ORDER_MONTH
LEFT JOIN {{ ref('link_part_supplier') }} lps ON lps.HK_PART = b.HK_PART AND lps.HK_SUPPLIER = b.HK_SUPPLIER
LEFT JOIN {{ ref('pit_part_supplier') }} pps ON pps.LK_PART_SUPPLIER = lps.LK_PART_SUPPLIER AND pps.AS_OF_DATE = o.ORDER_MONTH
LEFT JOIN {{ ref('sat_part_supplier') }} c
  ON c.LK_PART_SUPPLIER = pps.LK_PART_SUPPLIER AND c.EFFECTIVE_FROM = pps.EFFECTIVE_FROM AND c.LOAD_DATETIME = pps.LOAD_DATETIME
{% endcall %}
