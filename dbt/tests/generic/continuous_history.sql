{# Every key has one current version, and its versions follow each other without a gap or an overlap. #}
{% test continuous_history(model, column_name=none, key=none) %}
SELECT {{ key }}, VALID_FROM
FROM (
  SELECT {{ key }}, VALID_FROM, VALID_TO, IS_CURRENT,
    LEAD(VALID_FROM) OVER (PARTITION BY {{ key }} ORDER BY VALID_FROM) AS NEXT_FROM
  FROM {{ model }}
) v
WHERE IS_CURRENT <> (NEXT_FROM IS NULL)
   OR VALID_TO <> COALESCE(DATEADD(DAY, -1, NEXT_FROM)::DATE, TO_DATE('9999-12-31'))
{% endtest %}
