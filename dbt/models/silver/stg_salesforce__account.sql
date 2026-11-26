{{ config(materialized='view') }}

with source as (
    select * from {{ ref('brz_account') }}
),
cleaned as (
    -- Clean account attributes and retain timestamp precision for CDC ordering.
    select
        trim(account_id) as account_id,
        trim(account_name) as account_name,
        trim(industry) as industry,
        upper(trim(billing_country)) as billing_country,
        cast(annual_revenue as decimal(18, 2)) as annual_revenue,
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
    -- Keep the latest CDC version of each account.
    select
        *,
        row_number() over (
            partition by account_id
            order by system_modstamp desc, replay_id desc, _ingested_at desc
        ) as rn
    from cleaned
)
select
    a.* exclude (rn)
from ranked a
where a.rn = 1
  and a.account_id is not null
  and trim(a.account_id) <> ''
