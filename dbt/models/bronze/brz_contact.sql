{{ config(materialized='view') }}
-- Typed Contact CDC events.
select
    event_key, record_id as contact_id, change_type, commit_timestamp,
    sequence_number, replay_id, changed_fields_json, payload_json,
    {{ json_string('payload_json', 'account_id') }} as account_id,
        {{ json_string('payload_json', 'first_name') }} as first_name,
        {{ json_string('payload_json', 'last_name') }} as last_name,
        {{ json_string('payload_json', 'email') }} as email,
        {{ json_string('payload_json', 'title') }} as title,
    {{ json_typed('payload_json', 'is_deleted', 'boolean') }} as is_deleted,
    {{ json_timestamp('payload_json', 'created_date') }} as created_date,
    {{ json_timestamp('payload_json', 'system_modstamp') }} as system_modstamp,
    ingested_at
from {{ ref('bronze_cdc_events') }}
where object_name = 'Contact'
