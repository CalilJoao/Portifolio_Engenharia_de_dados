with orders as (
    select
        f.*,
        cast({{ dbt.date_trunc('month', 'f.order_date') }} as date) as month_start
    from {{ ref('fct_orders') }} as f
),

first_purchase as (
    select customer_unique_id, min(month_start) as first_month
    from orders
    group by customer_unique_id
)

select
    o.month_start,
    count(*)                                                        as orders,
    count(distinct o.customer_unique_id)                            as active_customers,
    count(distinct case when fp.first_month = o.month_start then o.customer_unique_id end) as new_customers,
    round(sum(o.items_value), 2)                                    as gmv,
    round(sum(o.freight_value), 2)                                  as freight,
    round({{ safe_divide('sum(o.items_value)', 'count(*)') }}, 2)    as avg_order_value,
    round(avg(o.review_score), 3)                                   as avg_review_score,
    round(100.0 * {{ safe_divide("sum(case when o.is_late then 1 else 0 end)", "sum(case when o.is_delivered then 1 else 0 end)") }}, 2) as late_delivery_pct,
    round(avg(case when o.is_delivered then o.delivery_days end), 2) as avg_delivery_days,
    round(100.0 * {{ safe_divide("sum(case when o.delivery_status = 'cancelado' then 1 else 0 end)", "count(*)") }}, 2) as canceled_pct,
    -- o dataset tem cauda rala no início/fim; o flag ajuda gráficos a não distorcer tendências
    count(*) >= 500                                                 as is_representative_month
from orders as o
left join first_purchase as fp
    on o.customer_unique_id = fp.customer_unique_id
group by o.month_start
