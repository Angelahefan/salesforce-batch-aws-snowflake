{{ config(
    materialized='incremental',
    unique_key='opportunity_key',
    incremental_strategy='merge',
    on_schema_change='fail'
) }}

with opportunities as (
    select * from {{ ref('stg_salesforce__opportunity') }}
)
select
    {{ dbt_utils.generate_surrogate_key(['o.opportunity_id']) }} as opportunity_key,
    a.account_key,
    s.stage_key,
    o.opportunity_id,
    o.account_id,
    o.owner_id,
    o.opportunity_name,
    o.stage_name,
    s.standard_stage,
    s.stage_group,
    o.amount,
    o.probability,
    cast(o.amount * o.probability / 100 as decimal(18, 2)) as weighted_amount,
    o.close_date,
    o.is_closed,
    o.is_won,
    o.is_deleted,
    o.system_modstamp,
    o._source_system,
    o._ingested_at as source_ingested_at,
    o._batch_id,
    current_timestamp as dbt_updated_at
from opportunities o
left join {{ ref('dim_account') }} a
    on o.account_id = a.account_id
    and o.system_modstamp >= a.dbt_valid_from
    and (
        o.system_modstamp < a.dbt_valid_to
        or a.dbt_valid_to is null
    )
left join {{ ref('dim_opportunity_stage') }} s
    on o.stage_name = s.source_stage
{% if is_incremental() %}
where o._ingested_at > (
    select coalesce(max(source_ingested_at), cast('1900-01-01' as timestamp)) from {{ this }}
)
{% endif %}
