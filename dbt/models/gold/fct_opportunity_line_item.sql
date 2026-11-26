{{ config(
    materialized='incremental',
    unique_key='opportunity_line_item_key',
    incremental_strategy='merge',
    on_schema_change='fail'
) }}

with line_items as (
    select * from {{ ref('stg_salesforce__opportunity_line_item') }}
),
opportunities as (
    select
        opportunity_id,
        account_id
    from {{ ref('stg_salesforce__opportunity') }}
)
select
    {{ dbt_utils.generate_surrogate_key(['l.opportunity_line_item_id']) }} as opportunity_line_item_key,
    {{ dbt_utils.generate_surrogate_key(['l.opportunity_id']) }} as opportunity_key,
    a.account_key,
    l.opportunity_line_item_id,
    l.opportunity_id,
    o.account_id,
    l.product_name,
    l.quantity,
    l.unit_price,
    l.total_price,
    l.is_deleted,
    l.system_modstamp,
    l._source_system,
    l._ingested_at as source_ingested_at,
    l._batch_id,
    current_timestamp as dbt_updated_at
from line_items l
left join opportunities o
    on l.opportunity_id = o.opportunity_id
left join {{ ref('dim_account') }} a
    on o.account_id = a.account_id
    and l.system_modstamp >= a.dbt_valid_from
    and (
        l.system_modstamp < a.dbt_valid_to
        or a.dbt_valid_to is null
    )
{% if is_incremental() %}
where l._ingested_at > (
    select coalesce(max(source_ingested_at), cast('1900-01-01' as timestamp)) from {{ this }}
)
{% endif %}
