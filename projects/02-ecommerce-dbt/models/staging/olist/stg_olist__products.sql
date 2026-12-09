with products as (
    select * from {{ source('olist', 'products') }}
),

translation as (
    select * from {{ source('olist', 'category_translation') }}
)

select
    cast(p.product_id as {{ dbt.type_string() }})                        as product_id,
    coalesce(cast(p.product_category_name as {{ dbt.type_string() }}), 'sem_categoria') as category_name_pt,
    coalesce(cast(t.product_category_name_english as {{ dbt.type_string() }}), 'uncategorized') as category_name_en,
    -- os nomes originais das colunas têm o typo "lenght"; corrigimos aqui, uma única vez
    cast(p.product_name_lenght as {{ dbt.type_int() }})                  as name_length,
    cast(p.product_description_lenght as {{ dbt.type_int() }})           as description_length,
    cast(p.product_photos_qty as {{ dbt.type_int() }})                   as photos_qty,
    cast(p.product_weight_g as {{ dbt.type_numeric() }})                 as weight_g,
    cast(p.product_length_cm as {{ dbt.type_numeric() }})                as length_cm,
    cast(p.product_height_cm as {{ dbt.type_numeric() }})                as height_cm,
    cast(p.product_width_cm as {{ dbt.type_numeric() }})                 as width_cm
from products as p
left join translation as t
    on p.product_category_name = t.product_category_name
