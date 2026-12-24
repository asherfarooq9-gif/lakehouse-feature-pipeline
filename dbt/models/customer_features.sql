with visible as (
    select moment.cutoff, moment.split, line.*
    from {{ ref('cutoffs') }} as moment
    inner join {{ ref('customer_lines') }} as line
        on {{ visible_at_cutoff('line', 'moment') }}
),

recent as (
    select *
    from visible
    where invoice_ts >= cutoff - to_days({{ var('window_days') }})
)

select
    customer_id,
    cutoff,
    split,
    date_diff('day', max(invoice_ts) filter (not is_cancellation), cutoff) as recency_days,
    date_diff('day', min(invoice_ts) filter (not is_cancellation), cutoff) as days_since_first_order_180d,
    count(distinct invoice_no) filter (
        not is_cancellation and invoice_ts >= cutoff - interval 30 day
    ) as orders_30d,
    count(distinct invoice_no) filter (
        not is_cancellation and invoice_ts >= cutoff - interval 90 day
    ) as orders_90d,
    count(distinct invoice_no) filter (not is_cancellation) as orders_180d,
    count(distinct stock_code) filter (not is_cancellation) as products_180d,
    count(distinct invoice_no) filter (is_cancellation) as cancellations_180d,
    cast(sum(line_amount) as decimal(18, 4)) as net_revenue_180d,
    max(invoice_ts) as latest_event_used,
    max(known_at) as latest_arrival_used
from recent
group by customer_id, cutoff, split
having count(*) filter (not is_cancellation) > 0
