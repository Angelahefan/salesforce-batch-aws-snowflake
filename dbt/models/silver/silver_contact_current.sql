{{ config(materialized='table') }}
-- SCD1 current state for Contact, tombstones retained.
select * from {{ ref('silver_contact_history') }} where is_current
