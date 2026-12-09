-- Reconciliação financeira: para pedidos entregues, o total pago deve bater com itens + frete
-- (tolerância de R$ 1 por juros de parcelamento/arredondamento). Até 1% de exceções é aceito:
-- o dataset público tem casos conhecidos de vouchers e pagamentos parciais.
{{ config(severity='error') }}

with delivered as (
    select
        order_id,
        abs(coalesce(payment_value, 0) - order_value) > 1 as mismatch
    from {{ ref('fct_orders') }}
    where order_status = 'delivered'
),

summary as (
    select
        sum(case when mismatch then 1 else 0 end) as mismatches,
        count(*) as total
    from delivered
)

select *
from summary
where mismatches > 0.01 * total
