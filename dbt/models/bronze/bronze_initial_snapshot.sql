{{ config(materialized='view') }}
select
    snapshot_id, object_name, record_id, scope_reason,
    cast(system_modstamp as timestamp) as system_modstamp,
    cast(created_date as timestamp) as created_date,
    is_deleted, history_origin,
    cast(observed_at as timestamp) as observed_at,
    payload_json, ingested_at
from {{ source('raw', 'raw_initial_snapshot') }}
