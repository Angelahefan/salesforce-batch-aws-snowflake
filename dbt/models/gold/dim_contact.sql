{{ config(
    materialized='table',
    post_hook="{{ apply_pii_mask(this, ['first_name', 'last_name', 'email']) }}"
) }}

-- SCD Type 2 dimension: one row per contact version from the snapshot.
select
    {{ dbt_utils.generate_surrogate_key(['contact_id', 'dbt_valid_from']) }} as contact_key,
    contact_id,
    account_id,
    first_name,
    last_name,
    email,
    title,
    is_deleted,
    dbt_valid_from,
    dbt_valid_to,
    case when dbt_valid_to is null then true else false end as is_current,
    _source_system,
    _ingested_at as source_ingested_at,
    current_timestamp as dbt_updated_at
from {{ ref('salesforce_contact_snapshot') }}
