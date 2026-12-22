-- Courier shifts in Lisbon local time. Shifts can cross midnight.
select
    trim(record:shift_id::string) as shift_id,
    {{ clean_id('record:courier_id') }} as courier_id,
    initcap(trim(record:city::string)) as city,
    lower(trim(record:vehicle_type::string)) as vehicle_type,
    {{ parse_timestamp('record:shift_start_ts') }} as shift_start_local,
    {{ parse_timestamp('record:shift_end_ts') }} as shift_end_local,
    datediff(
        'minute',
        {{ parse_timestamp('record:shift_start_ts') }},
        {{ parse_timestamp('record:shift_end_ts') }}
    ) / 60.0 as shift_hours,
    {{ parse_number('record:base_hourly_rate') }} as base_hourly_rate,
    {{ parse_number('record:peak_bonus_per_order') }} as peak_bonus_per_order,
    _copied_at
from {{ source('sheets', 'sheets_courier_shifts') }}
where nullif(trim(record:shift_id::string), '') is not null
