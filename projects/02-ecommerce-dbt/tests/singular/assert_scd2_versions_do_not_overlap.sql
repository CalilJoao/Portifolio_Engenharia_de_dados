-- SCD2: versões de um mesmo cliente não podem se sobrepor no tempo.
select a.customer_unique_id, a.version_number, b.version_number as other_version
from {{ ref('dim_customers') }} as a
inner join {{ ref('dim_customers') }} as b
    on a.customer_unique_id = b.customer_unique_id
    and a.version_number < b.version_number
where a.valid_to is null
   or a.valid_to > b.valid_from
