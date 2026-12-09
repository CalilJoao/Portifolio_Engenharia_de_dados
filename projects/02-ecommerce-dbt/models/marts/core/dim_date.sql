with spine as (
    {{ date_spine_days(var('calendar_start'), var('calendar_end')) }}
)

select
    cast(extract(year from date_day) * 10000 + extract(month from date_day) * 100 + extract(day from date_day) as {{ dbt.type_int() }}) as date_key,
    date_day,
    cast(extract(year from date_day) as {{ dbt.type_int() }})    as year,
    cast(extract(quarter from date_day) as {{ dbt.type_int() }}) as quarter,
    cast(extract(month from date_day) as {{ dbt.type_int() }})   as month,
    cast(extract(day from date_day) as {{ dbt.type_int() }})     as day_of_month,
    {{ iso_day_of_week('date_day') }}                            as day_of_week,
    case extract(month from date_day)
        when 1 then 'Janeiro' when 2 then 'Fevereiro' when 3 then 'Março' when 4 then 'Abril'
        when 5 then 'Maio' when 6 then 'Junho' when 7 then 'Julho' when 8 then 'Agosto'
        when 9 then 'Setembro' when 10 then 'Outubro' when 11 then 'Novembro' else 'Dezembro'
    end                                                          as month_name_pt,
    case {{ iso_day_of_week('date_day') }}
        when 1 then 'Seg' when 2 then 'Ter' when 3 then 'Qua' when 4 then 'Qui'
        when 5 then 'Sex' when 6 then 'Sáb' else 'Dom'
    end                                                          as day_name_pt,
    {{ iso_day_of_week('date_day') }} in (6, 7)                  as is_weekend,
    cast({{ dbt.date_trunc('month', 'date_day') }} as date)      as month_start
from spine
