{# First day of the month being loaded. An incremental model recalculates only what this month can change.
   Earlier months are complete: guard_period_order refuses a new month until the previous one has succeeded,
   and refuses older months. So no watermark is needed, and a repeated or corrected month is recalculated as a whole. #}
{% macro month_start() -%}
  TO_DATE('{{ load_period() }}01', 'YYYYMMDD')
{%- endmacro %}

{# Condition for tables with one row per key and month: only the month being loaded. Empty on a full build. #}
{% macro only_this_month(date_column) -%}
  {% if is_incremental() %}AND {{ date_column }} >= {{ month_start() }}{% endif %}
{%- endmacro %}

{# Orders that were delivered, corrected or got a corrected line this month, whatever the order's own date is.
   An order dated this month is always among them, so a corrected customer, part, supplier or stock row reaches its lines too.
   Both tables grow month after month, so Snowflake can skip the partitions of older months. #}
{% macro changed_orders() -%}
SELECT HK_ORDER FROM {{ ref('sat_order') }} WHERE EFFECTIVE_FROM >= {{ month_start() }}
UNION
SELECT HK_ORDER FROM {{ ref('bsat_order_line') }} WHERE EFFECTIVE_FROM >= {{ month_start() }}
{%- endmacro %}
