{{ config(materialized='view') }}
-- Active-only OpportunityLineItem for consumers.
select * from {{ ref('silver_opportunity_line_item_current') }} where not is_deleted
