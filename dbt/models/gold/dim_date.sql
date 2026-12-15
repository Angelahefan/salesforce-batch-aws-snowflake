{{ config(materialized='table') }}
-- Grain: one row per calendar date 2020-01-01..2030-12-31 (4018 days).
{% if target.type == 'snowflake' %}
select dateadd(day, seq4(), date '2020-01-01') as date_key,
       extract(year from date_key) as year,
       extract(month from date_key) as month,
       extract(day from date_key) as day,
       {{ year_month('date_key') }} as year_month
from table(generator(rowcount => 4018))
{% else %}
select cast(d as date) as date_key,
       extract(year from d) as year, extract(month from d) as month,
       extract(day from d) as day,
       {{ year_month('d') }} as year_month
from generate_series(date '2020-01-01', date '2030-12-31', interval 1 day) as t(d)
{% endif %}
