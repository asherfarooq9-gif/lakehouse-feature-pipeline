-- Any row returned here is a feature that used a sale from after its cutoff, or one not yet received.
select customer_id, cutoff
from {{ ref('customer_features') }}
where latest_event_used >= cutoff or latest_arrival_used > cutoff
