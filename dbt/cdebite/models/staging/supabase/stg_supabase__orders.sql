-- One row per order: latest version wins (incremental extracts overlap by design).
with source as (
    select * from {{ source('supabase', 'supabase_orders') }}
),

typed as (
    select
        {{ clean_id('record:order_id') }} as order_id,
        {{ clean_id('record:user_id') }} as user_id,
        {{ clean_id('record:restaurant_id') }} as restaurant_id,
        {{ clean_id('record:courier_id') }} as courier_id,
        nullif(upper(trim(record:promo_code::string)), '') as promo_code,
        lower(trim(record:order_status::string)) as order_status,
        try_to_decimal(record:subtotal_amount::string, 12, 2) as subtotal_amount,
        try_to_decimal(record:delivery_fee::string, 12, 2) as delivery_fee,
        coalesce(try_to_decimal(record:discount_amount::string, 12, 2), 0) as discount_amount,
        try_to_decimal(record:total_amount::string, 12, 2) as total_amount,
        try_to_timestamp_tz(record:placed_at::string) as placed_at,
        try_to_timestamp_tz(record:preparing_at::string) as preparing_at,
        try_to_timestamp_tz(record:picked_up_at::string) as picked_up_at,
        try_to_timestamp_tz(record:delivered_at::string) as delivered_at,
        try_to_timestamp_tz(record:cancelled_at::string) as cancelled_at,
        try_to_timestamp_tz(record:updated_at::string) as updated_at,
        _copied_at
    from source
)

select *
from typed
where order_id is not null
qualify row_number() over (
    partition by order_id order by updated_at desc nulls last, _copied_at desc
) = 1
