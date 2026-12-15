-- SCD2 intervals must not overlap; at most one open interval per key.
select a.opportunity_line_item_id
from {{ ref('silver_opportunity_line_item_history') }} a
join {{ ref('silver_opportunity_line_item_history') }} b
  on a.opportunity_line_item_id = b.opportunity_line_item_id and a.version_key < b.version_key
 and a.valid_from < coalesce(b.valid_to, timestamp '9999-12-31')
 and b.valid_from < coalesce(a.valid_to, timestamp '9999-12-31')
