{{ config(materialized='view') }}
-- Active-only Account for consumers.
select * from {{ ref('silver_account_current') }} where not is_deleted
