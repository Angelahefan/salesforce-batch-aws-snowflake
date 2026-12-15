{{ config(materialized='view') }}
-- Active-only Opportunity for consumers.
select * from {{ ref('silver_opportunity_current') }} where not is_deleted
