{{ config(materialized='table') }}
-- Grain: one row per contact (current, incl. deleted) + UNKNOWN member.
select contact_id, account_id, first_name, last_name, email, title,
       is_deleted, valid_from as effective_from
from {{ ref('silver_contact_current') }}
union all
select 'UNKNOWN', 'UNKNOWN', 'Unknown', 'Contact', null, null, false, null
