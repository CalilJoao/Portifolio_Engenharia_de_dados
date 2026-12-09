-- O dataset tem review_id repetido em pedidos diferentes; a chave natural é (review_id, order_id).
with source as (
    select * from {{ source('olist', 'order_reviews') }}
),

typed as (
    select
        cast(review_id as {{ dbt.type_string() }})                   as review_id,
        cast(order_id as {{ dbt.type_string() }})                    as order_id,
        cast(review_score as {{ dbt.type_int() }})                   as review_score,
        nullif(trim(cast(review_comment_title as {{ dbt.type_string() }})), '')   as comment_title,
        nullif(trim(cast(review_comment_message as {{ dbt.type_string() }})), '') as comment_message,
        cast(review_creation_date as {{ dbt.type_timestamp() }})     as created_at,
        cast(review_answer_timestamp as {{ dbt.type_timestamp() }})  as answered_at
    from source
),

deduplicated as (
    select
        *,
        row_number() over (partition by review_id, order_id order by answered_at desc) as rn
    from typed
)

select
    {{ dbt.concat(["review_id", "'-'", "order_id"]) }} as review_key,
    review_id,
    order_id,
    review_score,
    comment_title,
    comment_message,
    comment_message is not null as has_comment,
    created_at,
    answered_at
from deduplicated
where rn = 1
