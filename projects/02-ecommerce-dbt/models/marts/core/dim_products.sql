select
    product_id,
    category_name_pt,
    category_name_en,
    name_length,
    description_length,
    photos_qty,
    weight_g,
    length_cm,
    height_cm,
    width_cm,
    length_cm * height_cm * width_cm as volume_cm3,
    case
        when weight_g is null then 'desconhecido'
        when weight_g < 500 then 'leve'
        when weight_g < 5000 then 'medio'
        else 'pesado'
    end as weight_band
from {{ ref('stg_olist__products') }}
