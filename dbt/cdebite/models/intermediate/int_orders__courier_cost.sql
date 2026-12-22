-- Courier cost per order = active minutes x hourly rate (+ peak bonus).
-- Contribution margin counts variable costs only: idle shift time isn't caused by
-- any one order, so it's measured separately at shift level, not spread across orders.
-- Rate: the matched shift's rate, else the courier's average rate, else the overall average.

with orders as (
    select
        order_id,
        courier_id,
        picked_up_at,
        delivered_at,
        {{ to_business_tz('picked_up_at') }} as picked_up_local
    from {{ ref('stg_supabase__orders') }}
    where courier_id is not null and picked_up_at is not null and delivered_at is not null
),

shifts as (
    select * from {{ ref('stg_sheets__courier_shifts') }}
),

courier_rates as (
    select
        courier_id,
        avg(base_hourly_rate) as avg_rate,
        avg(peak_bonus_per_order) as avg_bonus
    from shifts
    group by courier_id
),

overall_rate as (
    select
        avg(base_hourly_rate) as avg_rate,
        avg(peak_bonus_per_order) as avg_bonus
    from shifts
),

matched as (
    select
        o.order_id,
        s.shift_id,
        s.base_hourly_rate,
        s.peak_bonus_per_order
    from orders as o
    inner join shifts as s
        on
            o.courier_id = s.courier_id
            and o.picked_up_local >= s.shift_start_local
            and o.picked_up_local < s.shift_end_local
    qualify row_number() over (partition by o.order_id order by s.shift_start_local) = 1
),

costed as (
    select
        o.order_id,
        m.shift_id,
        m.shift_id is not null as has_shift_match,
        datediff('minute', o.picked_up_at, o.delivered_at) as active_minutes,
        coalesce(m.base_hourly_rate, cr.avg_rate, r.avg_rate) as hourly_rate,
        hour(o.picked_up_local) in ({{ var('peak_hours') | join(', ') }}) as is_peak,
        coalesce(m.peak_bonus_per_order, cr.avg_bonus, r.avg_bonus) as bonus_rate
    from orders as o
    left join matched as m on o.order_id = m.order_id
    left join courier_rates as cr on o.courier_id = cr.courier_id
    cross join overall_rate as r
)

select
    order_id,
    shift_id,
    has_shift_match,
    is_peak,
    active_minutes,
    hourly_rate,
    iff(is_peak, bonus_rate, 0) as peak_bonus,
    active_minutes / 60.0 * hourly_rate + iff(is_peak, bonus_rate, 0) as courier_cost
from costed
