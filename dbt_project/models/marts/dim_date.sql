{{ config(materialized='table') }}

with dates as (
    select
        sequence(
            to_date('2020-01-01'),
            to_date('2030-12-31'),
            interval 1 day
        ) as date_day
)

select
    to_varchar(date_day, 'YYYY-MM-DD') as date_id,
    date_day as full_date,
    day(date_day) as day,
    month(date_day) as month,
    year(date_day) as year,
    dayofweek(date_day) as day_of_week,
    dayname(date_day) as day_name,
    monthname(date_day) as month_name,
    quarter(date_day) as quarter,
    case when dayofweek(date_day) in (1, 7) then true else false end as is_weekend
from dates
