{{ config(materialized='table') }}
-- Grain: one row per opportunity line item (current state).
select
    l.opportunity_line_item_id, l.opportunity_id,
    coalesce(a.account_id, 'UNKNOWN') as account_id,
    l.product_name, l.quantity, l.unit_price, l.total_price, l.is_deleted
from {{ ref('silver_opportunity_line_item_current') }} l
left join {{ ref('fct_opportunity') }} o on o.opportunity_id = l.opportunity_id
left join {{ ref('dim_account') }} a on a.account_id = o.account_id
