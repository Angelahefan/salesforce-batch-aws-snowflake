{{ config(materialized='view') }}
-- Deduped, ordered change log for OpportunityLineItem: baseline version + CDC events.
with baseline as (
    select record_id, {{ parse_timestamp('observed_at') }} as valid_from,
           0 as sequence_number, 'BASELINE' as change_type,
           'INITIAL_SNAPSHOT' as history_origin, payload_json,
           snapshot_id as version_key
    from {{ ref('bronze_initial_snapshot') }}
    where object_name = 'OpportunityLineItem'
),
events as (
    select record_id, commit_timestamp as valid_from, sequence_number,
           change_type, 'CDC' as history_origin, payload_json, event_key as version_key,
           row_number() over (partition by event_key order by ingested_at) as rn
    from {{ ref('bronze_cdc_events') }}
    where object_name = 'OpportunityLineItem'
)
select record_id, valid_from, sequence_number, change_type, history_origin,
       payload_json, version_key
from baseline
union all
select record_id, valid_from, sequence_number, change_type, history_origin,
       payload_json, version_key
from events where rn = 1
