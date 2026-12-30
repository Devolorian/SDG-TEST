-- The lines of each order must add up to the total the source gives for it, to the cent.
-- An order without lines is reported too.
WITH orders AS (
  SELECT h.ORDER_KEY, s.O_TOTALPRICE
  FROM {{ ref('hub_order') }} h
  JOIN {{ ref('sat_order') }} s ON s.HK_ORDER = h.HK_ORDER
  QUALIFY ROW_NUMBER() OVER (PARTITION BY h.HK_ORDER ORDER BY s.EFFECTIVE_FROM DESC, s.LOAD_DATETIME DESC) = 1
),
sales AS (
  SELECT ORDER_KEY, ROUND(SUM(TOTAL_AMOUNT), 2) AS TOTAL_AMOUNT
  FROM {{ ref('fact_sales') }}
  GROUP BY ORDER_KEY
)
SELECT o.ORDER_KEY, o.O_TOTALPRICE, f.TOTAL_AMOUNT
FROM orders o
LEFT JOIN sales f ON f.ORDER_KEY = o.ORDER_KEY
WHERE f.TOTAL_AMOUNT IS NULL OR f.TOTAL_AMOUNT <> o.O_TOTALPRICE
