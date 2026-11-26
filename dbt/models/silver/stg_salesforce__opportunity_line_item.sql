{{ config(materialized='view') }}

with source as (
    select * from {{ ref('brz_opportunity_line_item') }}
),
cleaned as (
    -- Clean the opportunity-line grain and retain timestamp precision for CDC ordering.
    select
        trim(opportunity_line_item_id) as opportunity_line_item_id,
        trim(opportunity_id) as opportunity_id,
        trim(product_name) as product_name,
        cast(quantity as decimal(18, 2)) as quantity,
        cast(unit_price as decimal(18, 2)) as unit_price,
        cast(total_price as decimal(18, 2)) as total_price,
        cast(system_modstamp as timestamp) as system_modstamp,
        cast(is_deleted as boolean) as is_deleted,
        cast(replay_id as bigint) as replay_id,
        trim(object_name) as object_name,
        trim(record_id) as record_id,
        upper(trim(change_type)) as change_type,
        cast(event_time as timestamp) as event_time,
        cast(ingested_at as timestamp) as ingested_at,
        _source_system,
        _source_relation,
        _ingested_at,
        _batch_id,
        _dbt_loaded_at
    from source
),
ranked as (
    -- Keep the latest CDC version of each opportunity line item.
    select
        *,
        row_number() over (
            partition by opportunity_line_item_id
            order by system_modstamp desc, replay_id desc, _ingested_at desc
        ) as rn
    from cleaned
)
select
    l.* exclude (rn)
from ranked l
where l.rn = 1
  and l.opportunity_line_item_id is not null
  and trim(l.opportunity_line_item_id) <> ''
  and l.opportunity_id is not null
  and trim(l.opportunity_id) <> ''
