{{ config(materialized='table') }}
-- SCD1 current state for Opportunity, tombstones retained.
select * from {{ ref('silver_opportunity_history') }} where is_current
