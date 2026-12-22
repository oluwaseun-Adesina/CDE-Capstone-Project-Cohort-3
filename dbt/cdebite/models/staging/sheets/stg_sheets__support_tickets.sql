-- Refund tickets. order_id arrives as '#UPPERCASE-UUID' in some rows; clean_id
-- fixes that so tickets join to Supabase orders. Keep raw_order_id for audit.
select
    trim(record:ticket_id::string) as ticket_id,
    {{ clean_id('record:order_id') }} as order_id,
    trim(record:order_id::string) as raw_order_id,
    lower(trim(record:reason::string)) as reason,
    {{ parse_number('record:refund_amount') }} as refund_amount,
    lower(trim(record:status::string)) as status,
    {{ parse_timestamp('record:created_at') }} as created_at_local,
    _copied_at
from {{ source('sheets', 'sheets_support_tickets') }}
where nullif(trim(record:ticket_id::string), '') is not null
