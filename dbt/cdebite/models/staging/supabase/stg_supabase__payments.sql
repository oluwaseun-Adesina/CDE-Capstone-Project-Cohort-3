-- One row per payment attempt (retries are real events, so they stay).
-- int_payments_resolved collapses them to one outcome per order.
with source as (
    select * from {{ source('supabase', 'supabase_payments') }}
),

typed as (
    select
        {{ clean_id('record:payment_id') }} as payment_id,
        {{ clean_id('record:order_id') }} as order_id,
        lower(trim(record:payment_method::string)) as payment_method,
        lower(trim(record:payment_status::string)) as payment_status,
        try_to_decimal(record:amount::string, 12, 2) as amount,
        upper(trim(record:currency::string)) as currency,
        nullif(trim(record:provider_txn_ref::string), '') as provider_txn_ref,
        try_to_number(record:attempt_number::string) as attempt_number,
        try_to_timestamp_tz(record:created_at::string) as created_at,
        try_to_timestamp_tz(record:updated_at::string) as updated_at,
        _copied_at
    from source
)

select *
from typed
where payment_id is not null
qualify row_number() over (
    partition by payment_id order by updated_at desc nulls last, _copied_at desc
) = 1
