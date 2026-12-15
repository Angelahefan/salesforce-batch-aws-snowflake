{{ config(materialized='view') }}
-- Typed OpportunityLineItem CDC events.
select
    event_key, record_id as opportunity_line_item_id, change_type, commit_timestamp,
    sequence_number, replay_id, changed_fields_json, payload_json,
    json_extract_string(payload_json, '$.opportunity_id') as opportunity_id,
        json_extract_string(payload_json, '$.product_name') as product_name,
        cast(json_extract(payload_json, '$.quantity') as double) as quantity,
        cast(json_extract(payload_json, '$.unit_price') as double) as unit_price,
        cast(json_extract(payload_json, '$.total_price') as double) as total_price,
    cast(json_extract(payload_json, '$.is_deleted') as boolean) as is_deleted,
    cast(json_extract_string(payload_json, '$.created_date') as timestamp) as created_date,
    cast(json_extract_string(payload_json, '$.system_modstamp') as timestamp) as system_modstamp,
    ingested_at
from {{ ref('bronze_cdc_events') }}
where object_name = 'OpportunityLineItem'
