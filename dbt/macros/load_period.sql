{# The month being loaded. Stops instead of silently building empty views when it is not passed. #}
{% macro load_period() -%}
  {%- set period = var('period', '') | string -%}
  {%- if execute and not modules.re.match('^20[0-9]{2}(0[1-9]|1[0-2])$', period) -%}
    {{ exceptions.raise_compiler_error("Pass the month to load: dbt build --vars '{period: \"202512\"}'. Got: '" ~ period ~ "'") }}
  {%- endif -%}
  {{ period }}
{%- endmacro %}
