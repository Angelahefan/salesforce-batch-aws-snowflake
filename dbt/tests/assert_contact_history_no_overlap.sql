-- SCD2 intervals must not overlap; at most one open interval per key.
select a.contact_id
from {{ ref('silver_contact_history') }} a
join {{ ref('silver_contact_history') }} b
  on a.contact_id = b.contact_id and a.version_key < b.version_key
 and a.valid_from < coalesce(b.valid_to, timestamp '9999-12-31')
 and b.valid_from < coalesce(a.valid_to, timestamp '9999-12-31')
