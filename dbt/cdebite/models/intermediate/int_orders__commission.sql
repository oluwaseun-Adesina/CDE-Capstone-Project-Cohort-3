-- Point-in-time join: each order gets the contract in force on its
-- Lisbon-local order date, not today's rate.
with orders as (
    select
        *,
        {{ to_business_tz('placed_at') }}::date as placed_date_local
    from {{ ref('stg_supabase__orders') }}
),

contracts as (
    select * from {{ ref('stg_sheets__restaurant_contracts') }}
)

select
    o.order_id,
    o.restaurant_id,
    o.placed_at,
    o.placed_date_local,
    o.subtotal_amount,
    c.contract_id,
    c.commission_rate,
    o.subtotal_amount * c.commission_rate as commission_amount,
    c.contract_id is not null as has_contract_match
from orders as o
left join contracts as c
    on
        o.restaurant_id = c.restaurant_id
        and o.placed_date_local between c.effective_from and c.effective_to
