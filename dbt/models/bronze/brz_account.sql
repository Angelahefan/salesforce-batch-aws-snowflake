{{ config(materialized='view') }}
-- Typed Account CDC events.
select
    event_key, record_id as account_id, change_type, commit_timestamp,
    sequence_number, replay_id, changed_fields_json, payload_json,
    json_extract_string(payload_json, '$.name') as name,
        json_extract_string(payload_json, '$.industry') as industry,
        json_extract_string(payload_json, '$.billing_country') as billing_country,
        cast(json_extract(payload_json, '$.annual_revenue') as double) as annual_revenue,
    cast(json_extract(payload_json, '$.is_deleted') as boolean) as is_deleted,
    cast(json_extract_string(payload_json, '$.created_date') as timestamp) as created_date,
    cast(json_extract_string(payload_json, '$.system_modstamp') as timestamp) as system_modstamp,
    ingested_at
from {{ ref('bronze_cdc_events') }}
where object_name = 'Account'
