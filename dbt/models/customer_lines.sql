select
    row_id, customer_id, invoice_no, stock_code, is_cancellation,
    invoice_ts, known_at, line_amount
from {{ source('silver', 'sales_lines') }}
where customer_id is not null
