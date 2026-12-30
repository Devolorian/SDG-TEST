{# Key of one version of a dimension row. Dimensions and facts both use it, so a fact needs no lookup in the dimension. #}
{% macro version_key(business_key, valid_from) -%}
  MD5({{ business_key }} || '|' || TO_CHAR({{ valid_from }}, 'YYYYMMDD'))
{%- endmacro %}
