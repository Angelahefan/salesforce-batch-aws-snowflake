{{ config(materialized='view') }}
select
    snapshot_id, object_name, record_id, scope_reason,
    {{ parse_timestamp('system_modstamp') }} as system_modstamp,
    {{ parse_timestamp('created_date') }} as created_date,
    is_deleted, history_origin,
    {{ parse_timestamp('observed_at') }} as observed_at,
    payload_json, ingested_at
from {{ source('raw', 'raw_initial_snapshot') }}
