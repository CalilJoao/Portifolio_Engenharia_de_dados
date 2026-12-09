{#
  SCD tipo 2 derivado de eventos ("gaps and islands").
  O Olist gera um customer_id por pedido; a pessoa é customer_unique_id e o endereço
  dela pode mudar entre compras. Cada "ilha" de pedidos consecutivos com o mesmo endereço
  vira uma versão da dimensão, válida de [valid_from, valid_to).
#}
with orders_with_address as (
    select
        c.customer_unique_id,
        c.zip_code_prefix,
        c.city,
        c.state,
        o.purchased_at,
        {{ dbt.concat(["c.zip_code_prefix", "'|'", "c.city", "'|'", "c.state"]) }} as address_key
    from {{ ref('stg_olist__orders') }} as o
    inner join {{ ref('stg_olist__customers') }} as c
        on o.customer_id = c.customer_id
),

flagged as (
    select
        *,
        case
            when lag(address_key) over (partition by customer_unique_id order by purchased_at) = address_key then 0
            else 1
        end as is_new_version
    from orders_with_address
),

islands as (
    select
        *,
        sum(is_new_version) over (
            partition by customer_unique_id order by purchased_at
            rows between unbounded preceding and current row
        ) as version_number
    from flagged
),

versions as (
    select
        customer_unique_id,
        version_number,
        min(zip_code_prefix)  as zip_code_prefix,
        min(city)             as city,
        min(state)            as state,
        min(purchased_at)     as valid_from,
        count(*)              as orders_in_version
    from islands
    group by customer_unique_id, version_number
)

select
    {{ dbt.hash(dbt.concat(["customer_unique_id", "'|'", "cast(version_number as " ~ dbt.type_string() ~ ")"])) }} as customer_key,
    customer_unique_id,
    version_number,
    zip_code_prefix,
    city,
    state,
    orders_in_version,
    valid_from,
    lead(valid_from) over (partition by customer_unique_id order by version_number) as valid_to
from versions
