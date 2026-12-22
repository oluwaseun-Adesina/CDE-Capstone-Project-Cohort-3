-- One row per order: revenue, costs, net contribution margin and delivery timings.
--
-- net_contribution_margin =
--     commission (subtotal x rate in force on the order date)
--   + delivery_fee
--   - discount x share funded by CDEBite     (var: discount_funded_by_platform_pct)
--   - courier cost (shift pay share + peak bonus)
--   - approved refunds
--
-- Margin is only calculated for delivered orders, and is left NULL when the
-- contract or the courier shift can't be matched (see the has_* flags), so a
-- missing input never quietly turns into a fake number.

with orders as (
    select * from {{ ref('stg_supabase__orders') }}
),

commission as (
    select * from {{ ref('int_orders__commission') }}
),

refunds as (
    select * from {{ ref('int_orders__refunds') }}
),

courier as (
    select * from {{ ref('int_orders__courier_cost') }}
),

joined as (
    select
        o.order_id,
        o.user_id,
        o.restaurant_id,
        o.courier_id,
        o.promo_code,
        o.order_status,
        o.placed_at,
        o.picked_up_at,
        o.delivered_at,
        {{ to_business_tz('o.placed_at') }} as placed_at_local,
        {{ to_business_tz('o.placed_at') }}::date as order_date_local,

        o.subtotal_amount,
        o.delivery_fee,
        o.discount_amount,
        o.total_amount,

        c.contract_id,
        c.commission_rate,
        c.commission_amount,
        cc.shift_id,
        cc.is_peak,
        cc.courier_cost,
        r.refund_reasons,
        coalesce(r.approved_refund_amount, 0) as refund_amount,
        o.discount_amount * {{ var('discount_funded_by_platform_pct') }} as platform_discount_cost,

        o.delivered_at is not null as is_delivered,
        coalesce(c.has_contract_match, false) as has_contract_match,
        coalesce(cc.has_shift_match, false) as has_shift_match,

        datediff('minute', o.placed_at, o.picked_up_at) as prep_minutes,
        datediff('minute', o.picked_up_at, o.delivered_at) as transit_minutes,
        datediff('minute', o.placed_at, o.delivered_at) as delivery_minutes
    from orders as o
    left join commission as c on o.order_id = c.order_id
    left join refunds as r on o.order_id = r.order_id
    left join courier as cc on o.order_id = cc.order_id
)

select
    *,
    case
        when is_delivered and has_contract_match and courier_cost is not null
            then
                commission_amount
                + delivery_fee
                - platform_discount_cost
                - courier_cost
                - refund_amount
    end as net_contribution_margin,

    delivery_minutes > {{ var('late_threshold_mins') }} as is_late,
    case
        when delivery_minutes is null or delivery_minutes <= {{ var('late_threshold_mins') }}
            then null
        when prep_minutes >= transit_minutes then 'kitchen'
        else 'delivery'
    end as delay_cause
from joined
