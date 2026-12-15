-- SCD2 intervals must not overlap; at most one open interval per key.
select a.account_id
from {{ ref('silver_account_history') }} a
join {{ ref('silver_account_history') }} b
  on a.account_id = b.account_id and a.version_key < b.version_key
 and a.valid_from < coalesce(b.valid_to, timestamp '9999-12-31')
 and b.valid_from < coalesce(a.valid_to, timestamp '9999-12-31')
