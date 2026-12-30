{# A month can be delivered again with fewer rows. The Raw Vault only gains rows, so what a corrected file left out is still there.
   RAW keeps the last delivered file of every month: it tells which orders and lines still count.
   This works because an order and its lines arrive only in the file of the order's own month (check order_date_in_period). #}

{# Number held as text in RAW, read the same way as in the staging models. #}
{% macro raw_key(column) -%}
  TO_NUMBER(NULLIF(TRIM({{ column }}), ''), 38, 0)
{%- endmacro %}

{# Delete for a pre_hook. A merge never deletes, so lines of this month that the source table no longer has go first.
   Lines that stay are not touched: they keep their CREATED_AT. Nothing on a first or full build. #}
{% macro delete_lines_not_in(source, order_column, date_column) -%}
{%- if is_incremental() -%}
DELETE FROM {{ this }} t
WHERE t.{{ date_column }} >= {{ month_start() }}
  AND NOT EXISTS (SELECT 1 FROM {{ source }} s WHERE s.{{ order_column }} = t.{{ order_column }} AND s.LINE_NUMBER = t.LINE_NUMBER)
{%- endif -%}
{%- endmacro %}
