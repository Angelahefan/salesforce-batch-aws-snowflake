{{ config(materialized='view') }}
-- Typed Contact CDC events.
select
    event_key, record_id as contact_id, change_type, commit_timestamp,
    sequence_number, replay_id, changed_fields_json, payload_json,
    json_extract_string(payload_json, '$.account_id') as account_id,
        json_extract_string(payload_json, '$.first_name') as first_name,
        json_extract_string(payload_json, '$.last_name') as last_name,
        json_extract_string(payload_json, '$.email') as email,
        json_extract_string(payload_json, '$.title') as title,
    cast(json_extract(payload_json, '$.is_deleted') as boolean) as is_deleted,
    cast(json_extract_string(payload_json, '$.created_date') as timestamp) as created_date,
    cast(json_extract_string(payload_json, '$.system_modstamp') as timestamp) as system_modstamp,
    ingested_at
from {{ ref('bronze_cdc_events') }}
where object_name = 'Contact'
