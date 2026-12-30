-- The loaded month must hold the stock positions of its file: the same number of rows and the same total quantity.
WITH fact AS (
  SELECT COUNT(*) AS POSITIONS, SUM(AVAILABLE_QUANTITY) AS QUANTITY
  FROM {{ ref('fact_inventory') }}
  WHERE SNAPSHOT_DATE = {{ month_start() }}
),
delivered AS (
  SELECT COUNT(*) AS POSITIONS, SUM(TRY_TO_NUMBER(TRIM(PS_AVAILQTY), 38, 0)) AS QUANTITY
  FROM {{ source('raw_tpch', 'PARTSUPP') }}
  WHERE _PERIOD = '{{ load_period() }}'
)
SELECT f.POSITIONS, f.QUANTITY, d.POSITIONS AS POSITIONS_DELIVERED, d.QUANTITY AS QUANTITY_DELIVERED
FROM fact f
CROSS JOIN delivered d
WHERE f.POSITIONS <> d.POSITIONS OR f.QUANTITY IS DISTINCT FROM d.QUANTITY
