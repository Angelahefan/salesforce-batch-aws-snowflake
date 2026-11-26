{{ config(materialized='view') }}

-- Bronze view: preserve source values and append operational lineage metadata.
select
    contact_id,
    account_id,
    first_name,
    last_name,
    email,
    title,
    system_modstamp,
    is_deleted,
    replay_id,
    object_name,
    record_id,
    change_type,
    event_time,
    ingested_at,
    'salesforce' as _source_system,
    'raw.contact_cdc' as _source_relation,
    coalesce(cast(ingested_at as timestamp), current_timestamp) as _ingested_at,
    '{{ invocation_id }}' as _batch_id,
    current_timestamp as _dbt_loaded_at
from {{ source('raw', 'contact_cdc') }}
