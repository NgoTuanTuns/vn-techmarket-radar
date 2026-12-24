with dates as (
    select cast(unnest(generate_series(date '2026-01-01', date '2027-12-31', interval 1 day)) as date) as full_date
)
select
    cast(strftime(full_date, '%Y%m%d') as int) as date_key,
    full_date,
    extract(week from full_date) as week_of_year,
    extract(month from full_date) as month,
    extract(year from full_date) as year
from dates
