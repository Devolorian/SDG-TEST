-- Bridge from the order line to its order, customer, part, supplier and stock: three links walked once, with the hub keys.
-- The sales fact reads this table instead of the hubs and links.
{{ config(materialized='incremental', incremental_strategy='merge', unique_key=['HK_ORDER', 'LINE_NUMBER'], on_schema_change='fail', pre_hook="{{ delete_lines_not_in(ref('bsat_order_line'), 'HK_ORDER', 'ORDER_MONTH') }}", schema='BUSINESS_VAULT', tags=['sdg_monthly_load', 'business_vault']) }}

WITH {% if is_incremental() %}changed AS (
  {{ changed_orders() }}
),
{% endif %}orders AS (
  SELECT HK_ORDER, O_CUSTKEY, DATE_TRUNC('MONTH', O_ORDERDATE)::DATE AS ORDER_MONTH
  FROM {{ ref('sat_order') }}
  {% if is_incremental() %}WHERE HK_ORDER IN (SELECT HK_ORDER FROM changed){% endif %}
  QUALIFY ROW_NUMBER() OVER (PARTITION BY HK_ORDER ORDER BY EFFECTIVE_FROM DESC, LOAD_DATETIME DESC) = 1
),
customers AS (
  -- An order moved to another customer keeps both link rows: the customer number in its satellite tells which one counts.
  SELECT o.HK_ORDER, l.LK_ORDER_CUSTOMER, l.HK_CUSTOMER, h.CUSTOMER_KEY
  FROM orders o
  JOIN {{ ref('link_order_customer') }} l ON l.HK_ORDER = o.HK_ORDER
  JOIN {{ ref('hub_customer') }} h ON h.HK_CUSTOMER = l.HK_CUSTOMER AND h.CUSTOMER_KEY = o.O_CUSTKEY
)
SELECT
  b.LK_ORDER_LINE,
  b.HK_ORDER,
  b.LINE_NUMBER,
  o.ORDER_MONTH,
  c.LK_ORDER_CUSTOMER,
  c.HK_CUSTOMER,
  b.HK_PART,
  b.HK_SUPPLIER,
  ps.LK_PART_SUPPLIER,
  ho.ORDER_KEY,
  c.CUSTOMER_KEY,
  hp.PART_KEY,
  hs.SUPPLIER_KEY
-- BSAT_ORDER_LINE already holds the link row that counts for each line.
FROM {{ ref('bsat_order_line') }} b
JOIN {{ ref('hub_order') }} ho ON ho.HK_ORDER = b.HK_ORDER
-- Left joins from here on: a missing key leaves an empty column that the tests report, instead of losing the line.
LEFT JOIN orders o ON o.HK_ORDER = b.HK_ORDER
LEFT JOIN customers c ON c.HK_ORDER = b.HK_ORDER
LEFT JOIN {{ ref('hub_part') }} hp ON hp.HK_PART = b.HK_PART
LEFT JOIN {{ ref('hub_supplier') }} hs ON hs.HK_SUPPLIER = b.HK_SUPPLIER
LEFT JOIN {{ ref('link_part_supplier') }} ps ON ps.HK_PART = b.HK_PART AND ps.HK_SUPPLIER = b.HK_SUPPLIER
{% if is_incremental() %}WHERE b.HK_ORDER IN (SELECT HK_ORDER FROM changed){% endif %}
