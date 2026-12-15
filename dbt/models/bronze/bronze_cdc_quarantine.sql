{{ config(materialized='view') }}
select *,
    case
        when event_key is null then 'missing event_key'
        when record_id is null then 'missing record_id'
        when change_type not in ('CREATE','UPDATE','DELETE','UNDELETE') then 'bad change_type'
        when schema_version <> 1 then 'unsupported schema_version'
    end as quarantine_reason
from {{ source('raw', 'raw_cdc_events') }}
where event_key is null or record_id is null
   or change_type not in ('CREATE','UPDATE','DELETE','UNDELETE')
   or schema_version <> 1
