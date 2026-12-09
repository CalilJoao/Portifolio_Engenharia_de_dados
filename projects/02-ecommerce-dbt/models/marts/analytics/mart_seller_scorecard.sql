-- Scorecard de vendedores com classificação por desempenho (volume, prazo e satisfação).
with base as (
    select
        i.seller_id,
        count(distinct i.order_id)                                                     as orders,
        round(sum(i.item_price), 2)                                                    as gmv,
        round(avg(i.review_score), 3)                                                  as avg_review_score,
        round(100.0 * {{ safe_divide("sum(case when i.is_late then 1 else 0 end)", "count(*)") }}, 2) as late_pct,
        min(i.order_date)                                                              as first_sale_date,
        max(i.order_date)                                                              as last_sale_date
    from {{ ref('fct_order_items') }} as i
    where i.order_status not in ('canceled', 'unavailable')
    group by i.seller_id
)

select
    b.*,
    s.state,
    s.region,
    case
        when b.orders >= 50 and b.avg_review_score >= 4.2 and b.late_pct <= 5 then 'ouro'
        when b.orders >= 10 and b.avg_review_score >= 3.8 and b.late_pct <= 12 then 'prata'
        when b.orders >= 10 then 'atencao'
        else 'iniciante'
    end as tier
from base as b
left join {{ ref('dim_sellers') }} as s
    on b.seller_id = s.seller_id
