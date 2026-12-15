{{ config(enabled=false) }}
-- Disabled Phase 2: event-derived SCD2 is authoritative (ADR-009).
{% snapshot salesforce_account_snapshot %}

{{
    config(
        target_schema='snapshots',
        unique_key='account_id',
        strategy='timestamp',
        updated_at='system_modstamp',
        invalidate_hard_deletes=True
    )
}}

-- Track history of business attributes only; batch-level lineage columns are excluded
-- so that a new load of unchanged data does not create a new version.
select
    account_id,
    account_name,
    industry,
    billing_country,
    annual_revenue,
    is_deleted,
    system_modstamp,
    _source_system,
    _ingested_at
from {{ ref('stg_salesforce__account') }}

{% endsnapshot %}
