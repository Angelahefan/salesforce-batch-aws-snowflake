{{ config(materialized='table') }}
-- Event-derived SCD2 for Contact. Full rebuild each run: deterministic and
-- late-event safe (affected keys recomputed from the ordered change log;
-- volumes are small, incremental affected-key merge is Phase 3+ concern).
with recursive ranked as (
    select *, row_number() over (
        partition by record_id
        order by valid_from, sequence_number, version_key) as rn
    from {{ ref('stg_salesforce__contact') }}
),
merged as (
    select record_id, rn, valid_from, change_type, history_origin, version_key,
           cast(payload_json as json) as merged_payload
    from ranked where rn = 1
    union all
    select r.record_id, r.rn, r.valid_from, r.change_type, r.history_origin, r.version_key,
           json_merge_patch(m.merged_payload, cast(r.payload_json as json))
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
    record_id as contact_id,
    version_key,
    json_extract_string(cast(merged_payload as varchar), '$.account_id') as account_id,
        json_extract_string(cast(merged_payload as varchar), '$.first_name') as first_name,
        json_extract_string(cast(merged_payload as varchar), '$.last_name') as last_name,
        json_extract_string(cast(merged_payload as varchar), '$.email') as email,
        json_extract_string(cast(merged_payload as varchar), '$.title') as title,
    coalesce(cast(json_extract(cast(merged_payload as varchar), '$.is_deleted') as boolean),
             change_type = 'DELETE') as is_deleted,
    cast(json_extract_string(cast(merged_payload as varchar), '$.created_date') as timestamp) as created_date,
    cast(json_extract_string(cast(merged_payload as varchar), '$.system_modstamp') as timestamp) as system_modstamp,
    change_type, history_origin, history_complete_from,
    valid_from, valid_to,
    valid_to is null as is_current
from versions
