-- Agrega itens, pagamentos e avaliações no grão de pedido (evita fan-out nos joins da fato).
with items as (
    select
        order_id,
        count(*)                       as items_count,
        count(distinct seller_id)      as sellers_count,
        count(distinct product_id)     as products_count,
        sum(item_price)                as items_value,
        sum(freight_value)             as freight_value
    from {{ ref('stg_olist__order_items') }}
    group by order_id
),

payments_ranked as (
    select
        order_id,
        payment_type,
        installments,
        payment_value,
        row_number() over (partition by order_id order by payment_value desc, payment_seq) as rn
    from {{ ref('stg_olist__payments') }}
),

payments as (
    select
        order_id,
        sum(payment_value)                                      as payment_value,
        count(*)                                                as payment_methods_count,
        max(installments)                                       as installments_max,
        max(case when rn = 1 then payment_type end)             as main_payment_type
    from payments_ranked
    group by order_id
),

reviews as (
    select
        order_id,
        avg(review_score)                                       as review_score,
        min(review_score)                                       as review_score_min,
        max(case when has_comment then 1 else 0 end) = 1        as has_review_comment
    from {{ ref('stg_olist__reviews') }}
    group by order_id
)

select
    o.order_id,
    coalesce(i.items_count, 0)          as items_count,
    coalesce(i.sellers_count, 0)        as sellers_count,
    coalesce(i.products_count, 0)       as products_count,
    coalesce(i.items_value, 0)          as items_value,
    coalesce(i.freight_value, 0)        as freight_value,
    coalesce(i.items_value, 0) + coalesce(i.freight_value, 0) as order_value,
    p.payment_value,
    p.payment_methods_count,
    p.installments_max,
    p.main_payment_type,
    r.review_score,
    r.review_score_min,
    coalesce(r.has_review_comment, false) as has_review_comment
from {{ ref('stg_olist__orders') }} as o
left join items as i on o.order_id = i.order_id
left join payments as p on o.order_id = p.order_id
left join reviews as r on o.order_id = r.order_id
