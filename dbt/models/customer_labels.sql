select
    feature.customer_id,
    feature.cutoff,
    cast(count(line.row_id) > 0 as integer) as bought_again
from {{ ref('customer_features') }} as feature
left join {{ ref('customer_lines') }} as line
    on line.customer_id = feature.customer_id
    and not line.is_cancellation
    and line.invoice_ts >= feature.cutoff
    and line.invoice_ts < feature.cutoff + to_days({{ var('label_days') }})
group by feature.customer_id, feature.cutoff
