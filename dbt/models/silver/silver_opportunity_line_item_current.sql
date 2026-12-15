{{ config(materialized='table') }}
-- SCD1 current state for OpportunityLineItem, tombstones retained.
select * from {{ ref('silver_opportunity_line_item_history') }} where is_current
