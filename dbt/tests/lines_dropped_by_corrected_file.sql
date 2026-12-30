-- Warning only: lines of the loaded month that an earlier file had and the last one does not. They are no longer in FACT_SALES.
-- A file that lost orders and their lines by mistake looks the same as a correction, so someone should see it.
{{ config(severity='warn') }}

SELECT DISTINCT h.ORDER_KEY, l.LINE_NUMBER
FROM {{ ref('link_order_line') }} l
JOIN {{ ref('sat_order_line') }} s ON s.LK_ORDER_LINE = l.LK_ORDER_LINE
JOIN {{ ref('hub_order') }} h ON h.HK_ORDER = l.HK_ORDER
LEFT JOIN {{ ref('bsat_order_line') }} b ON b.HK_ORDER = l.HK_ORDER AND b.LINE_NUMBER = l.LINE_NUMBER
WHERE s.EFFECTIVE_FROM >= {{ month_start() }} AND b.HK_ORDER IS NULL
