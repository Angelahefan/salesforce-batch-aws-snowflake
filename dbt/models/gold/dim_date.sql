{{ config(materialized='table') }}
-- Grain: one row per calendar date 2020-01-01..2030-12-31.
select cast(d as date) as date_key,
       extract(year from d) as year, extract(month from d) as month,
       extract(day from d) as day,
       strftime(d, '%Y-%m') as year_month
from generate_series(date '2020-01-01', date '2030-12-31', interval 1 day) as t(d)
