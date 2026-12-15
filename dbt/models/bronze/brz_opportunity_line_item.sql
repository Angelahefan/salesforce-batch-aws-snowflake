{{ config(materialized='view') }}
-- Typed OpportunityLineItem CDC events.
select
    event_key, record_id as opportunity_line_item_id, change_type, commit_timestamp,
    sequence_number, replay_id, changed_fields_json, payload_json,
    {{ json_string('payload_json', 'opportunity_id') }} as opportunity_id,
        {{ json_string('payload_json', 'product_name') }} as product_name,
        {{ json_typed('payload_json', 'quantity', 'double') }} as quantity,
        {{ json_typed('payload_json', 'unit_price', 'double') }} as unit_price,
        {{ json_typed('payload_json', 'total_price', 'double') }} as total_price,
    {{ json_typed('payload_json', 'is_deleted', 'boolean') }} as is_deleted,
    {{ json_timestamp('payload_json', 'created_date') }} as created_date,
    {{ json_timestamp('payload_json', 'system_modstamp') }} as system_modstamp,
    ingested_at
from {{ ref('bronze_cdc_events') }}
where object_name = 'OpportunityLineItem'
