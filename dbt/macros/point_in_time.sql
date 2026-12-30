{# Point-in-time table: for every delivered month, the satellite row that was in force for each key.
   A row is in force from its EFFECTIVE_FROM; for a month delivered twice, the last load counts.
   Each run adds one month. A repeated month is replaced. #}
{% macro point_in_time(satellite, hash_key) -%}
SELECT
  s.{{ hash_key }},
  m.AS_OF_DATE,
  s.EFFECTIVE_FROM,
  s.LOAD_DATETIME
FROM {{ ref('as_of_month') }} m
JOIN {{ ref(satellite) }} s ON s.EFFECTIVE_FROM <= m.AS_OF_DATE {{ only_this_month('m.AS_OF_DATE') }}
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY s.{{ hash_key }}, m.AS_OF_DATE ORDER BY s.EFFECTIVE_FROM DESC, s.LOAD_DATETIME DESC
) = 1
{%- endmacro %}
