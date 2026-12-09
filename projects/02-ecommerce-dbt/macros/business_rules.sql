{#
  Regra de negócio de entrega centralizada (usada em fct_orders e coberta por unit test).
#}
{% macro delivery_status(status_col, delivered_col, estimated_col) -%}
    case
        when {{ status_col }} in ('canceled', 'unavailable') then 'cancelado'
        when {{ delivered_col }} is null then 'nao_entregue'
        when {{ dbt.datediff(estimated_col, delivered_col, 'day') }} > {{ var('late_tolerance_days') }} then 'atrasado'
        else 'no_prazo'
    end
{%- endmacro %}
