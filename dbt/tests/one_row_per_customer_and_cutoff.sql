select customer_id, cutoff
from {{ ref('training_set') }}
group by all
having count(*) > 1
