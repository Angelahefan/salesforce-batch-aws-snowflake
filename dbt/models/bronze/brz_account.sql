{{ config(materialized='view') }}

-- Bronze view: preserve source values and append operational lineage metadata.
select
    account_id,
    account_name,
    industry,
    billing_country,
    annual_revenue,
    system_modstamp,
    is_deleted,
    replay_id,
    object_name,
    record_id,
    change_type,
    event_time,
    ingested_at,
    'salesforce' as _source_system,
    'raw.account_cdc' as _source_relation,
    coalesce(cast(ingested_at as timestamp), current_timestamp) as _ingested_at,
    '{{ invocation_id }}' as _batch_id,
    current_timestamp as _dbt_loaded_at
from {{ source('raw', 'account_cdc') }}