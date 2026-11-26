{{ config(
    materialized='table',
    post_hook="{{ apply_pii_mask(this, []) }}"
) }}

-- SCD Type 2 dimension: one row per account version from the snapshot.
select
    {{ dbt_utils.generate_surrogate_key(['account_id', 'dbt_valid_from']) }} as account_key,
    account_id,
    account_name,
    industry,
    billing_country,
    annual_revenue,
    is_deleted,
    dbt_valid_from,
    dbt_valid_to,
    case when dbt_valid_to is null then true else false end as is_current,
    _source_system,
    _ingested_at as source_ingested_at,
    current_timestamp as dbt_updated_at
from {{ ref('salesforce_account_snapshot') }}
