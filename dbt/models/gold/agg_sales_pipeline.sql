{{ config(materialized='table') }}
-- Grain: one row per stage_name x close year-month (active opportunities).
-- Currency: single-currency simulator amounts, no FX conversion.
select stage_name, {{ year_month('close_date') }} as close_year_month,
       count(*) as opportunity_count, sum(amount) as total_amount,
       sum(weighted_amount) as weighted_amount
from {{ ref('fct_opportunity') }}
where not is_deleted
group by stage_name, close_year_month
