-- Métricas de prazo por pedido. A regra de status fica na macro delivery_status (unit test em _intermediate.yml).
select
    order_id,
    customer_id,
    order_status,
    purchased_at,
    approved_at,
    delivered_to_carrier_at,
    delivered_to_customer_at,
    estimated_delivery_at,
    cast(purchased_at as date) as order_date,
    {{ dbt.datediff('purchased_at', 'approved_at', 'hour') }} as hours_to_approve,
    {{ dbt.datediff('purchased_at', 'delivered_to_customer_at', 'day') }} as delivery_days,
    {{ dbt.datediff('purchased_at', 'estimated_delivery_at', 'day') }} as estimated_days,
    {{ dbt.datediff('estimated_delivery_at', 'delivered_to_customer_at', 'day') }} as delay_days,
    {{ delivery_status('order_status', 'delivered_to_customer_at', 'estimated_delivery_at') }} as delivery_status
from {{ ref('stg_olist__orders') }}
