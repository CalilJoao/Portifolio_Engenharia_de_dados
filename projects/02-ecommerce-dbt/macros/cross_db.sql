{#
  Macros com adapter.dispatch: o mesmo modelo compila para DuckDB e Databricks.
#}

{# Uma linha por dia entre start e end (inclusive), coluna date_day #}
{% macro date_spine_days(start_date, end_date) -%}
    {{ return(adapter.dispatch('date_spine_days', 'olist_ecommerce')(start_date, end_date)) }}
{%- endmacro %}

{% macro duckdb__date_spine_days(start_date, end_date) -%}
    select cast(range as date) as date_day
    from range(date '{{ start_date }}', date '{{ end_date }}' + interval 1 day, interval 1 day)
{%- endmacro %}

{% macro databricks__date_spine_days(start_date, end_date) -%}
    select explode(sequence(to_date('{{ start_date }}'), to_date('{{ end_date }}'), interval 1 day)) as date_day
{%- endmacro %}

{% macro spark__date_spine_days(start_date, end_date) -%}
    {{ databricks__date_spine_days(start_date, end_date) }}
{%- endmacro %}


{# Dia da semana ISO: 1 = segunda ... 7 = domingo #}
{% macro iso_day_of_week(col) -%}
    {{ return(adapter.dispatch('iso_day_of_week', 'olist_ecommerce')(col)) }}
{%- endmacro %}

{% macro duckdb__iso_day_of_week(col) -%} isodow({{ col }}) {%- endmacro %}

{% macro databricks__iso_day_of_week(col) -%} (weekday({{ col }}) + 1) {%- endmacro %}

{% macro spark__iso_day_of_week(col) -%} (weekday({{ col }}) + 1) {%- endmacro %}


{# Divisão segura: nulo quando o denominador é zero #}
{% macro safe_divide(numerator, denominator) -%}
    ({{ numerator }}) / nullif({{ denominator }}, 0)
{%- endmacro %}
