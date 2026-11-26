{{ config(
    materialized='table',
    post_hook="{{ apply_pii_mask(this, []) }}"
) }}

select
    {{ dbt_utils.generate_surrogate_key(['source_stage']) }} as stage_key,
    source_stage,
    standard_stage,
    stage_group,
    is_closed,
    is_won,
    current_timestamp as dbt_updated_at
from {{ ref('opportunity_stage_mapping') }}
