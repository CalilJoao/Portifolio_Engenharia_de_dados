with items as (
    select
        i.*,
        p.category_name_en,
        p.category_name_pt
    from {{ ref('fct_order_items') }} as i
    left join {{ ref('dim_products') }} as p
        on i.product_id = p.product_id
    where i.order_status not in ('canceled', 'unavailable')
),

by_category as (
    select
        category_name_en,
        min(category_name_pt)                       as category_name_pt,
        count(distinct order_id)                    as orders,
        count(*)                                    as items_sold,
        round(sum(item_price), 2)                   as gmv,
        round(avg(item_price), 2)                   as avg_item_price,
        round(avg(freight_value), 2)                as avg_freight,
        round(avg(review_score), 3)                 as avg_review_score,
        round(100.0 * {{ safe_divide("sum(case when is_late then 1 else 0 end)", "count(*)") }}, 2) as late_pct
    from items
    group by category_name_en
)

select
    *,
    round(100.0 * gmv / sum(gmv) over (), 3)        as gmv_share_pct,
    rank() over (order by gmv desc)                 as gmv_rank
from by_category
