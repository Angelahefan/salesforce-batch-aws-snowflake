{{ config(materialized='view') }}
-- Validated CDC events; malformed rows go to bronze_cdc_quarantine.
select
    event_key, source, object_name, record_id, change_type,
    {{ parse_timestamp('commit_timestamp') }} as commit_timestamp,
    sequence_number, changed_fields_json, replay_id, schema_version,
    batch_id, payload_json, ingested_at
from {{ source('raw', 'raw_cdc_events') }}
where event_key is not null and record_id is not null
  and change_type in ('CREATE','UPDATE','DELETE','UNDELETE')
  and schema_version = 1
