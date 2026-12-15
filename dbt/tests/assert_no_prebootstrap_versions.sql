-- Baseline versions start at observed time, never backdated to cutoff.
select contact_id from {{ ref('silver_contact_history') }}
where history_origin = 'INITIAL_SNAPSHOT'
  and valid_from < timestamp '2026-07-01'
