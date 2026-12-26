with date_spine as (
    select
        dateadd(
            day,
            row_number() over (order by seq4()) - 1,
            to_date('2020-01-01')
        ) as date_day
    from table(generator(rowcount => 4018))
)

select
    cast(to_char(date_day, 'YYYYMMDD') as integer) as date_key,
    to_varchar(date_day, 'YYYY-MM-DD') as date_id,
    date_day as full_date,
    day(date_day) as day,
    month(date_day) as month,
    year(date_day) as year,
    dayofweekiso(date_day) as day_of_week,
    dayname(date_day) as day_name,
    monthname(date_day) as month_name,
    quarter(date_day) as quarter,
    dayofweekiso(date_day) in (6, 7) as is_weekend
from date_spine
