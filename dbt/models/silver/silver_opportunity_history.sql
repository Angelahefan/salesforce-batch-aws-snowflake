{{ config(materialized='table') }}
-- Event-derived SCD2 for Opportunity. Full rebuild each run: deterministic and
-- late-event safe (affected keys recomputed from the ordered change log;
-- volumes are small, incremental affected-key merge is Phase 3+ concern).
with recursive ranked as (
    select *, row_number() over (
        partition by record_id
        order by valid_from, sequence_number, version_key) as rn
    from {{ ref('stg_salesforce__opportunity') }}
),
merged as (
    select record_id, rn, valid_from, change_type, history_origin, version_key,
           payload_json as merged_payload
    from ranked where rn = 1
    union all
    select r.record_id, r.rn, r.valid_from, r.change_type, r.history_origin, r.version_key,
           {{ merge_payload('m.merged_payload', 'r.payload_json', ['id', 'account_id', 'owner_id', 'name', 'stage_name', 'amount', 'probability', 'close_date', 'is_closed', 'is_won', 'is_deleted', 'created_date', 'system_modstamp']) }}
    from ranked r join merged m
      on m.record_id = r.record_id and r.rn = m.rn + 1
),
versions as (
    select *,
        lead(valid_from) over (partition by record_id order by rn) as valid_to,
        min(valid_from) over (partition by record_id) as history_complete_from
    from merged
)
select
    record_id as opportunity_id,
    version_key,
    {{ json_string('merged_payload', 'account_id') }} as account_id,
        {{ json_string('merged_payload', 'owner_id') }} as owner_id,
        {{ json_string('merged_payload', 'name') }} as name,
        {{ json_string('merged_payload', 'stage_name') }} as stage_name,
        {{ json_typed('merged_payload', 'amount', 'double') }} as amount,
        {{ json_typed('merged_payload', 'probability', 'double') }} as probability,
        {{ json_date('merged_payload', 'close_date') }} as close_date,
        {{ json_typed('merged_payload', 'is_closed', 'boolean') }} as is_closed,
        {{ json_typed('merged_payload', 'is_won', 'boolean') }} as is_won,
    coalesce({{ json_typed('merged_payload', 'is_deleted', 'boolean') }},
             change_type = 'DELETE') as is_deleted,
    {{ json_timestamp('merged_payload', 'created_date') }} as created_date,
    {{ json_timestamp('merged_payload', 'system_modstamp') }} as system_modstamp,
    change_type, history_origin, history_complete_from,
    valid_from, valid_to,
    valid_to is null as is_current
from versions
