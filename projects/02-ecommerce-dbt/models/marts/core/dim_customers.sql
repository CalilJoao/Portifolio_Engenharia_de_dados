-- Dimensão de clientes SCD tipo 2 (uma linha por versão de endereço).
select
    h.customer_key,
    h.customer_unique_id,
    h.version_number,
    h.zip_code_prefix,
    h.city,
    h.state,
    s.state_name,
    s.region,
    h.orders_in_version,
    h.valid_from,
    h.valid_to,
    h.valid_to is null as is_current
from {{ ref('int_customers__address_history') }} as h
left join {{ ref('brazil_states') }} as s
    on h.state = s.uf
