with source as (
    select * from {{ source('olist', 'customers') }}
)

select
    cast(customer_id as {{ dbt.type_string() }})          as customer_id,
    cast(customer_unique_id as {{ dbt.type_string() }})   as customer_unique_id,
    -- CEP com 5 dígitos: o CSV perde zeros à esquerda quando lido como número
    lpad(cast(customer_zip_code_prefix as {{ dbt.type_string() }}), 5, '0') as zip_code_prefix,
    lower(trim(cast(customer_city as {{ dbt.type_string() }})))   as city,
    upper(trim(cast(customer_state as {{ dbt.type_string() }})))  as state
from source
