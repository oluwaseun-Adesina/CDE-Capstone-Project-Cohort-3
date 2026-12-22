-- Approved refunds per order. One order can have several tickets.
select
    order_id,
    count(*) as approved_ticket_count,
    sum(refund_amount) as approved_refund_amount,
    listagg(distinct reason, ', ') within group (order by reason) as refund_reasons
from {{ ref('stg_sheets__support_tickets') }}
where
    status = 'approved'
    and order_id is not null
group by order_id
