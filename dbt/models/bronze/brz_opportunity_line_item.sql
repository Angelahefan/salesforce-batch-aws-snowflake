{{ config(materialized='view') }}

-- Bronze view: preserve source values and append operational lineage metadata.
select
    opportunity_line_item_id,
    opportunity_id,
    product_name,
    quantity,
    unit_price,
    total_price,
    system_modstamp,
    is_deleted,
    replay_id,
    object_name,
    record_id,
    change_type,
    event_time,
    ingested_at,
    'salesforce' as _source_system,
    'raw.opportunity_line_item_cdc' as _source_relation,
    coalesce(cast(ingested_at as timestamp), current_timestamp) as _ingested_at,
    '{{ invocation_id }}' as _batch_id,
    current_timestamp as _dbt_loaded_at
from {{ source('raw', 'opportunity_line_item_cdc') }}