{# Adds CREATED_AT, UPDATED_AT and RUN_ID to a mart table that is rebuilt on every run, in full or for the changed part.
   The rebuilt rows are compared with the table as it was: an unchanged row keeps its three values, so a repeated
   run leaves the table identical. RUN_ID is the run that added the row or last changed it.

   Use as {% call with_audit_columns(['KEY_COLUMN']) %} SELECT ... {% endcall %}; the key must be unique.
   changed_only: an incremental run returns only new and changed rows, so the merge touches nothing else. #}
{% macro with_audit_columns(key, changed_only=false) -%}
  {%- set audit = ['CREATED_AT', 'UPDATED_AT', 'RUN_ID'] -%}
  {%- set query = caller() -%}
  {%- set now = "'" ~ run_started_at.strftime('%Y-%m-%d %H:%M:%S.%f') ~ "'::TIMESTAMP_NTZ" -%}  {# UTC, one value for the whole table #}
  {%- set run = "'" ~ (var('run_id', invocation_id) | string | replace("'", "''")) ~ "'" -%}
  {%- set old = load_relation(this) if execute else none -%}
  {%- set old_columns = adapter.get_columns_in_relation(old) | map(attribute='name') | map('upper') | list if old else [] -%}
  {%- set keep = audit | reject('in', old_columns) | list | length == 0 -%}  {# false on the first build, or before the table had these columns #}
WITH rebuilt AS (
{{ query }}
)
SELECT
  n.*,
{%- if keep %}
  {%- set columns = get_columns_in_query(query) | map('upper') | list %}
  {%- set same_columns = columns | sort == old_columns | reject('in', audit) | sort | list %}
  {%- set unchanged %}o.CREATED_AT IS NOT NULL
    {%- if same_columns %}{% for c in columns %} AND n.{{ c }} IS NOT DISTINCT FROM o.{{ c }}{% endfor %}{% else %} AND FALSE{% endif %}
  {%- endset %}
  COALESCE(o.CREATED_AT, {{ now }}) AS CREATED_AT,
  CASE WHEN {{ unchanged }} THEN o.UPDATED_AT ELSE {{ now }} END AS UPDATED_AT,
  CASE WHEN {{ unchanged }} THEN o.RUN_ID ELSE {{ run }} END::VARCHAR AS RUN_ID
FROM rebuilt n
LEFT JOIN {{ old }} o ON {% for k in key %}{{ ' AND ' if not loop.first }}o.{{ k }} = n.{{ k }}{% endfor %}
{%- if changed_only and is_incremental() %}
WHERE NOT ({{ unchanged }})
{%- endif %}
{%- else %}
  {{ now }} AS CREATED_AT,
  {{ now }} AS UPDATED_AT,
  {{ run }}::VARCHAR AS RUN_ID
FROM rebuilt n
{%- endif %}
{%- endmacro %}
