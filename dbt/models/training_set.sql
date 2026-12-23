select feature.* exclude (latest_event_used, latest_arrival_used), label.bought_again
from {{ ref('customer_features') }} as feature
inner join {{ ref('customer_labels') }} as label using (customer_id, cutoff)
