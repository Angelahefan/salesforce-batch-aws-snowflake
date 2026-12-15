{{ config(materialized='table') }}
-- SCD1 current state for Account, tombstones retained.
select * from {{ ref('silver_account_history') }} where is_current
