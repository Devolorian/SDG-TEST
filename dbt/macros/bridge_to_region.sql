{# Bridge from a customer or supplier through its country to the region: the links in force in each delivered month.
   Links only gain rows, so after a move to another country the old and the new link row are both there.
   The country number in the satellite row in force tells which one counts.
   Left joins: a missing link leaves an empty key that the tests report, instead of losing the row. #}
{% macro bridge_to_region(entity, nation_column) -%}
{%- set hk = 'HK_' ~ entity | upper -%}
{%- set lk = 'LK_' ~ entity | upper ~ '_NATION' -%}
WITH nations AS (
  SELECT l.{{ hk }}, l.{{ lk }}, l.HK_NATION, h.NATION_KEY
  FROM {{ ref('link_' ~ entity ~ '_nation') }} l
  JOIN {{ ref('hub_nation') }} h ON h.HK_NATION = l.HK_NATION
),
regions AS (
  SELECT p.AS_OF_DATE, l.HK_NATION, l.LK_NATION_REGION, l.HK_REGION
  FROM {{ ref('pit_nation') }} p
  JOIN {{ ref('sat_nation') }} s
    ON s.HK_NATION = p.HK_NATION AND s.EFFECTIVE_FROM = p.EFFECTIVE_FROM AND s.LOAD_DATETIME = p.LOAD_DATETIME
  JOIN {{ ref('link_nation_region') }} l ON l.HK_NATION = p.HK_NATION
  JOIN {{ ref('hub_region') }} h ON h.HK_REGION = l.HK_REGION AND h.REGION_KEY = s.N_REGIONKEY
)
SELECT
  p.{{ hk }},
  p.AS_OF_DATE,
  n.{{ lk }},
  n.HK_NATION,
  r.LK_NATION_REGION,
  r.HK_REGION
FROM {{ ref('pit_' ~ entity) }} p
JOIN {{ ref('sat_' ~ entity) }} s
  ON s.{{ hk }} = p.{{ hk }} AND s.EFFECTIVE_FROM = p.EFFECTIVE_FROM AND s.LOAD_DATETIME = p.LOAD_DATETIME
LEFT JOIN nations n ON n.{{ hk }} = p.{{ hk }} AND n.NATION_KEY = s.{{ nation_column }}
LEFT JOIN regions r ON r.HK_NATION = n.HK_NATION AND r.AS_OF_DATE = p.AS_OF_DATE
WHERE TRUE {{ only_this_month('p.AS_OF_DATE') }}
{%- endmacro %}
