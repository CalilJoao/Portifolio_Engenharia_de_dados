{# Testes genéricos próprios: o projeto não depende de pacotes externos (dbt_utils etc.). #}

{% test positive_value(model, column_name) %}
    select * from {{ model }} where {{ column_name }} <= 0
{% endtest %}

{% test string_length(model, column_name, length) %}
    select * from {{ model }}
    where {{ column_name }} is not null and length({{ column_name }}) <> {{ length }}
{% endtest %}

{% test value_between(model, column_name, min_value, max_value) %}
    select * from {{ model }}
    where {{ column_name }} < {{ min_value }} or {{ column_name }} > {{ max_value }}
{% endtest %}

{% test unique_combination(model, columns) %}
    select {{ columns | join(', ') }}, count(*) as n
    from {{ model }}
    group by {{ columns | join(', ') }}
    having count(*) > 1
{% endtest %}

{# SCD2: cada chave natural deve ter exatamente uma versão vigente #}
{% test one_current_version_per_key(model, key_column) %}
    select {{ key_column }}, sum(case when is_current then 1 else 0 end) as current_versions
    from {{ model }}
    group by {{ key_column }}
    having sum(case when is_current then 1 else 0 end) <> 1
{% endtest %}
