{{ config(materialized='table') }}
-- Grain: one row per account (current, incl. deleted) + UNKNOWN member.
select account_id, name as account_name, industry, billing_country,
       annual_revenue, is_deleted, valid_from as effective_from
from {{ ref('silver_account_current') }}
union all
select 'UNKNOWN', 'Unknown Account', null, null, null, false, null
