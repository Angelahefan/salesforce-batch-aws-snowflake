{{ config(materialized='view') }}
-- Typed Account CDC events.
select
    event_key, record_id as account_id, change_type, commit_timestamp,
    sequence_number, replay_id, changed_fields_json, payload_json,
    {{ json_string('payload_json', 'name') }} as name,
        {{ json_string('payload_json', 'industry') }} as industry,
        {{ json_string('payload_json', 'customer_segment') }} as customer_segment,
        {{ json_string('payload_json', 'billing_country') }} as billing_country,
        {{ json_typed('payload_json', 'annual_revenue', 'double') }} as annual_revenue,
    {{ json_typed('payload_json', 'is_deleted', 'boolean') }} as is_deleted,
    {{ json_timestamp('payload_json', 'created_date') }} as created_date,
    {{ json_timestamp('payload_json', 'system_modstamp') }} as system_modstamp,
    ingested_at
from {{ ref('bronze_cdc_events') }}
where object_name = 'Account'
