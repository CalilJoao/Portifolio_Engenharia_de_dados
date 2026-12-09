select
    sl.seller_id,
    sl.zip_code_prefix,
    sl.city,
    sl.state,
    s.state_name,
    s.region
from {{ ref('stg_olist__sellers') }} as sl
left join {{ ref('brazil_states') }} as s
    on sl.state = s.uf
