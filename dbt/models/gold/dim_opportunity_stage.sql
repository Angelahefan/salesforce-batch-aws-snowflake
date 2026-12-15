{{ config(materialized='table') }}
select source_stage as stage_name, standard_stage, stage_group,
       cast(is_closed as boolean) as is_closed,
       cast(is_won as boolean) as is_won
from {{ ref('opportunity_stage_mapping') }}
