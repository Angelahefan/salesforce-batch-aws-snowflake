{{ config(materialized='table') }}
-- Event-derived SCD2 for OpportunityLineItem. Full rebuild each run: deterministic and
-- late-event safe (affected keys recomputed from the ordered change log;
-- volumes are small, incremental affected-key merge is Phase 3+ concern).
with recursive ranked as (
    select *, row_number() over (
        partition by record_id
        order by valid_from, sequence_number, version_key) as rn
    from {{ ref('stg_salesforce__opportunity_line_item') }}
),
merged as (
    select record_id, rn, valid_from, change_type, history_origin, version_key,
           payload_json as merged_payload
    from ranked where rn = 1
    union all
    select r.record_id, r.rn, r.valid_from, r.change_type, r.history_origin, r.version_key,
           {{ merge_payload('m.merged_payload', 'r.payload_json', ['id', 'opportunity_id', 'product_name', 'quantity', 'unit_price', 'total_price', 'is_deleted', 'created_date', 'system_modstamp']) }}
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
    record_id as opportunity_line_item_id,
    version_key,
    {{ json_string('merged_payload', 'opportunity_id') }} as opportunity_id,
        {{ json_string('merged_payload', 'product_name') }} as product_name,
        {{ json_typed('merged_payload', 'quantity', 'double') }} as quantity,
        {{ json_typed('merged_payload', 'unit_price', 'double') }} as unit_price,
        {{ json_typed('merged_payload', 'total_price', 'double') }} as total_price,
    coalesce({{ json_typed('merged_payload', 'is_deleted', 'boolean') }},
             change_type = 'DELETE') as is_deleted,
    {{ json_timestamp('merged_payload', 'created_date') }} as created_date,
    {{ json_timestamp('merged_payload', 'system_modstamp') }} as system_modstamp,
    change_type, history_origin, history_complete_from,
    valid_from, valid_to,
    valid_to is null as is_current
from versions
