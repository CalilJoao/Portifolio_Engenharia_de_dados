-- Fato de pedidos (grão: 1 linha por pedido), com a versão do cliente vigente na data da compra.
with orders as (
    select * from {{ ref('int_orders__delivery') }}
),

metrics as (
    select * from {{ ref('int_orders__items_payments_reviews') }}
),

customers as (
    select customer_id, customer_unique_id from {{ ref('stg_olist__customers') }}
)

select
    o.order_id,
    c.customer_unique_id,
    dc.customer_key,
    cast(extract(year from o.order_date) * 10000 + extract(month from o.order_date) * 100 + extract(day from o.order_date) as {{ dbt.type_int() }}) as order_date_key,
    o.order_date,
    o.order_status,
    o.purchased_at,
    o.approved_at,
    o.delivered_to_carrier_at,
    o.delivered_to_customer_at,
    o.estimated_delivery_at,
    o.hours_to_approve,
    o.delivery_days,
    o.estimated_days,
    o.delay_days,
    o.delivery_status,
    o.delivery_status = 'atrasado' as is_late,
    o.delivered_to_customer_at is not null as is_delivered,
    m.items_count,
    m.sellers_count,
    m.products_count,
    m.items_value,
    m.freight_value,
    m.order_value,
    {{ safe_divide('m.freight_value', 'm.order_value') }} as freight_ratio,
    m.payment_value,
    m.payment_methods_count,
    m.installments_max,
    m.main_payment_type,
    m.review_score,
    m.review_score_min,
    m.has_review_comment
from orders as o
inner join metrics as m
    on o.order_id = m.order_id
left join customers as c
    on o.customer_id = c.customer_id
left join {{ ref('dim_customers') }} as dc
    on c.customer_unique_id = dc.customer_unique_id
    and o.purchased_at >= dc.valid_from
    and (o.purchased_at < dc.valid_to or dc.valid_to is null)
