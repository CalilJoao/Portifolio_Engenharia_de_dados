-- Fato de itens (grão: 1 linha por item de pedido). Base para análises de produto e vendedor.
select
    i.order_item_key,
    i.order_id,
    i.order_item_seq,
    i.product_id,
    i.seller_id,
    o.customer_key,
    o.order_date_key,
    o.order_date,
    o.order_status,
    o.delivery_status,
    o.is_late,
    o.review_score,
    i.shipping_limit_at,
    i.item_price,
    i.freight_value,
    i.item_price + i.freight_value as item_total
from {{ ref('stg_olist__order_items') }} as i
inner join {{ ref('fct_orders') }} as o
    on i.order_id = o.order_id
