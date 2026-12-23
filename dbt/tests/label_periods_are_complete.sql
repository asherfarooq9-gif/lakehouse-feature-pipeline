-- A cutoff whose 90 days are not over yet would give wrong "did not buy" labels.
select moment.cutoff
from {{ ref('cutoffs') }} as moment
where moment.cutoff + to_days({{ var('label_days') }}) > (
    select max(invoice_ts) from {{ source('silver', 'sales_lines') }}
)
