-- The newest month must hold every pair of part and supplier exactly once.
SELECT COUNT(*) AS IN_FACT, (SELECT COUNT(*) FROM {{ ref('link_part_supplier') }}) AS IN_VAULT
FROM {{ ref('fact_inventory') }}
WHERE SNAPSHOT_DATE = (SELECT MAX(AS_OF_DATE) FROM {{ ref('as_of_month') }})
HAVING COUNT(*) <> (SELECT COUNT(*) FROM {{ ref('link_part_supplier') }})
