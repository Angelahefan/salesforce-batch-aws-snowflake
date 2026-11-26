{{ config(materialized='view') }}

with source as (
    select * from {{ ref('brz_contact') }}
),
cleaned as (
    -- Clean contact attributes and retain timestamp precision for CDC ordering.
    select
        trim(contact_id) as contact_id,
        trim(account_id) as account_id,
        trim(first_name) as first_name,
        trim(last_name) as last_name,
        nullif(lower(trim(email)), '') as email,
        trim(title) as title,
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
    -- Keep the latest CDC version of each contact (soft deletes remain flagged by is_deleted).
    select
        *,
        row_number() over (
            partition by contact_id
            order by system_modstamp desc, replay_id desc, _ingested_at desc
        ) as rn
    from cleaned
)
select
    c.* exclude (rn)
from ranked c
where c.rn = 1
  and c.contact_id is not null
  and trim(c.contact_id) <> ''
