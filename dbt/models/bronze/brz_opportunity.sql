{{ config(materialized='view') }}
-- Typed Opportunity CDC events.
select
    event_key, record_id as opportunity_id, change_type, commit_timestamp,
    sequence_number, replay_id, changed_fields_json, payload_json,
    {{ json_string('payload_json', 'account_id') }} as account_id,
        {{ json_string('payload_json', 'owner_id') }} as owner_id,
        {{ json_string('payload_json', 'name') }} as name,
        {{ json_string('payload_json', 'stage_name') }} as stage_name,
        {{ json_typed('payload_json', 'amount', 'double') }} as amount,
        {{ json_typed('payload_json', 'probability', 'double') }} as probability,
        {{ json_date('payload_json', 'close_date') }} as close_date,
        {{ json_typed('payload_json', 'is_closed', 'boolean') }} as is_closed,
        {{ json_typed('payload_json', 'is_won', 'boolean') }} as is_won,
    {{ json_typed('payload_json', 'is_deleted', 'boolean') }} as is_deleted,
    {{ json_timestamp('payload_json', 'created_date') }} as created_date,
    {{ json_timestamp('payload_json', 'system_modstamp') }} as system_modstamp,
    ingested_at
from {{ ref('bronze_cdc_events') }}
where object_name = 'Opportunity'
