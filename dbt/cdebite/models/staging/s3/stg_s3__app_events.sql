-- One row per event. event_properties stays semi-structured (VARIANT):
-- pull specific keys out in intermediate models once you know what's in it.
with source as (
    select * from {{ source('s3', 's3_app_events') }}
),

typed as (
    select
        nullif(trim(record:event_id::string), '') as event_id,
        nullif(trim(record:session_id::string), '') as session_id,
        {{ clean_id('record:user_id') }} as user_id,
        {{ clean_id('record:order_id') }} as order_id,
        {{ clean_id('record:restaurant_id') }} as restaurant_id,
        lower(trim(record:event_name::string)) as event_name,
        try_to_timestamp_tz(record:event_timestamp::string) as event_timestamp,
        try_to_timestamp_tz(record:ingested_at::string) as ingested_at,
        nullif(upper(trim(record:promo_code::string)), '') as promo_code,
        lower(trim(record:device_platform::string)) as device_platform,
        trim(record:app_version::string) as app_version,
        initcap(trim(record:city::string)) as city,
        case
            when is_object(record:event_properties) then record:event_properties
            else try_parse_json(record:event_properties::string)
        end as event_properties,
        _copied_at
    from source
)

select *
from typed
where event_id is not null
qualify row_number() over (partition by event_id order by _copied_at desc) = 1
