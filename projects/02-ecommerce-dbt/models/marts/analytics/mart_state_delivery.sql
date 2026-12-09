-- Logística por UF do cliente (estado da versão do endereço vigente na compra).
select
    c.state,
    min(c.state_name)                                                        as state_name,
    min(c.region)                                                            as region,
    count(*)                                                                 as orders,
    round(sum(o.items_value), 2)                                             as gmv,
    round(avg(case when o.is_delivered then o.delivery_days end), 2)          as avg_delivery_days,
    round(avg(o.estimated_days), 2)                                          as avg_estimated_days,
    round(100.0 * {{ safe_divide("sum(case when o.is_late then 1 else 0 end)", "sum(case when o.is_delivered then 1 else 0 end)") }}, 2) as late_delivery_pct,
    round(100.0 * avg(o.freight_ratio), 2)                                   as avg_freight_share_pct,
    round(avg(o.review_score), 3)                                            as avg_review_score
from {{ ref('fct_orders') }} as o
inner join {{ ref('dim_customers') }} as c
    on o.customer_key = c.customer_key
group by c.state
