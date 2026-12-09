{#
  Schemas previsíveis: em vez do padrão do dbt (<target_schema>_<custom>), usa
  olist_<camada> — ex.: olist_staging, olist_core, olist_analytics.
  Fica igual no DuckDB e no Unity Catalog, o que simplifica BI e API.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        olist
    {%- else -%}
        olist_{{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
