{{ config(materialized='view') }}
-- Typed Opportunity CDC events.
select
    event_key, record_id as opportunity_id, change_type, commit_timestamp,
    sequence_number, replay_id, changed_fields_json, payload_json,
    json_extract_string(payload_json, '$.account_id') as account_id,
        json_extract_string(payload_json, '$.owner_id') as owner_id,
        json_extract_string(payload_json, '$.name') as name,
        json_extract_string(payload_json, '$.stage_name') as stage_name,
        cast(json_extract(payload_json, '$.amount') as double) as amount,
        cast(json_extract(payload_json, '$.probability') as double) as probability,
        cast(json_extract_string(payload_json, '$.close_date') as date) as close_date,
        cast(json_extract(payload_json, '$.is_closed') as boolean) as is_closed,
        cast(json_extract(payload_json, '$.is_won') as boolean) as is_won,
    cast(json_extract(payload_json, '$.is_deleted') as boolean) as is_deleted,
    cast(json_extract_string(payload_json, '$.created_date') as timestamp) as created_date,
    cast(json_extract_string(payload_json, '$.system_modstamp') as timestamp) as system_modstamp,
    ingested_at
from {{ ref('bronze_cdc_events') }}
where object_name = 'Opportunity'
