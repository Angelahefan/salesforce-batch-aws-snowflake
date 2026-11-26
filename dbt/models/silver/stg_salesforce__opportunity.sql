{{ config(materialized='view') }}

with source as (
    select * from {{ ref('brz_opportunity') }}
),
cleaned as (
    -- Clean opportunity attributes and retain timestamp precision for CDC ordering.
    select
        trim(opportunity_id) as opportunity_id,
        trim(account_id) as account_id,
        trim(owner_id) as owner_id,
        trim(opportunity_name) as opportunity_name,
        trim(stage_name) as stage_name,
        cast(amount as decimal(18, 2)) as amount,
        cast(probability as decimal(8, 4)) as probability,
        cast(close_date as date) as close_date,
        cast(is_closed as boolean) as is_closed,
        cast(is_won as boolean) as is_won,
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
    -- Keep the latest CDC version of each opportunity.
    select
        *,
        row_number() over (
            partition by opportunity_id
            order by system_modstamp desc, replay_id desc, _ingested_at desc
        ) as rn
    from cleaned
)
select
    o.* exclude (rn)
from ranked o
where o.rn = 1
  and o.opportunity_id is not null
  and trim(o.opportunity_id) <> ''
