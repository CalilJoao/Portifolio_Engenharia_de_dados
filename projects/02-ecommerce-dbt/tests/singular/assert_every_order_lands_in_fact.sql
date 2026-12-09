-- Completude: nenhum pedido da staging pode se perder no caminho até a fato.
select s.order_id
from {{ ref('stg_olist__orders') }} as s
left join {{ ref('fct_orders') }} as f
    on s.order_id = f.order_id
where f.order_id is null
