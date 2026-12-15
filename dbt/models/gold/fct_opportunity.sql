{{ config(materialized='table') }}
-- Grain: one row per opportunity (current state, incl. deleted flag).
select
    o.opportunity_id,
    coalesce(a.account_id, 'UNKNOWN') as account_id,
    o.stage_name, o.amount, o.probability,
    o.amount * o.probability / 100.0 as weighted_amount,
    o.close_date, o.is_closed, o.is_won, o.is_deleted
from {{ ref('silver_opportunity_current') }} o
left join {{ ref('dim_account') }} a on a.account_id = o.account_id
