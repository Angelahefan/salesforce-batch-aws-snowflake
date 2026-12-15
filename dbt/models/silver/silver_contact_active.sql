{{ config(materialized='view') }}
-- Active-only Contact for consumers.
select * from {{ ref('silver_contact_current') }} where not is_deleted
