-- Retenção por coorte de primeira compra (mês 0 = mês da primeira compra).
with purchases as (
    select distinct
        customer_unique_id,
        cast({{ dbt.date_trunc('month', 'order_date') }} as date) as month_start
    from {{ ref('fct_orders') }}
    where order_status not in ('canceled', 'unavailable')
),

cohorts as (
    select customer_unique_id, min(month_start) as cohort_month
    from purchases
    group by customer_unique_id
),

activity as (
    select
        c.cohort_month,
        {{ dbt.datediff('c.cohort_month', 'p.month_start', 'month') }} as months_since_first,
        p.customer_unique_id
    from purchases as p
    inner join cohorts as c
        on p.customer_unique_id = c.customer_unique_id
),

sizes as (
    select cohort_month, count(*) as cohort_size
    from cohorts
    group by cohort_month
)

select
    a.cohort_month,
    a.months_since_first,
    s.cohort_size,
    count(distinct a.customer_unique_id)                                       as active_customers,
    round(100.0 * count(distinct a.customer_unique_id) / s.cohort_size, 3)     as retention_pct
from activity as a
inner join sizes as s
    on a.cohort_month = s.cohort_month
group by a.cohort_month, a.months_since_first, s.cohort_size
