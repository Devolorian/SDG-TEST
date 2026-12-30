-- In the newest month, the region reached through the links must be the one the current dimension rows show.
WITH bridges AS (
  SELECT 'customer' AS ENTITY, h.CUSTOMER_KEY AS BUSINESS_KEY, b.AS_OF_DATE, b.HK_REGION
  FROM {{ ref('bridge_customer_region') }} b
  JOIN {{ ref('hub_customer') }} h ON h.HK_CUSTOMER = b.HK_CUSTOMER
  UNION ALL
  SELECT 'supplier', h.SUPPLIER_KEY, b.AS_OF_DATE, b.HK_REGION
  FROM {{ ref('bridge_supplier_region') }} b
  JOIN {{ ref('hub_supplier') }} h ON h.HK_SUPPLIER = b.HK_SUPPLIER
),
dimensions AS (
  SELECT 'customer' AS ENTITY, CUSTOMER_KEY AS BUSINESS_KEY, REGION FROM {{ ref('dim_customer') }} WHERE IS_CURRENT
  UNION ALL
  SELECT 'supplier', SUPPLIER_KEY, REGION FROM {{ ref('dim_supplier') }} WHERE IS_CURRENT
),
regions AS (
  SELECT HK_REGION, R_NAME
  FROM {{ ref('sat_region') }}
  QUALIFY ROW_NUMBER() OVER (PARTITION BY HK_REGION ORDER BY EFFECTIVE_FROM DESC, LOAD_DATETIME DESC) = 1
)
SELECT d.ENTITY, d.BUSINESS_KEY, d.REGION, r.R_NAME AS REGION_IN_BRIDGE
FROM dimensions d
LEFT JOIN bridges b
  ON b.ENTITY = d.ENTITY AND b.BUSINESS_KEY = d.BUSINESS_KEY AND b.AS_OF_DATE = (SELECT MAX(AS_OF_DATE) FROM {{ ref('as_of_month') }})
LEFT JOIN regions r ON r.HK_REGION = b.HK_REGION
WHERE r.R_NAME IS DISTINCT FROM d.REGION
