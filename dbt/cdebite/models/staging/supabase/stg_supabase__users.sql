with source as (
    select * from {{ source('supabase', 'supabase_users') }}
),

typed as (
    select
        {{ clean_id('record:user_id') }} as user_id,
        initcap(trim(record:full_name::string)) as full_name,
        {{ clean_email('record:email') }} as email,
        regexp_like(
            {{ clean_email('record:email') }},
            '^[a-z0-9._%+-]+@[a-z0-9.-]+\\.[a-z]{2,}$'
        ) as is_valid_email,
        nullif(regexp_replace(record:phone_number::string, '[^0-9+]', ''), '') as phone_number,
        initcap(trim(record:city::string)) as city,
        try_to_timestamp_tz(record:signup_at::string) as signup_at,
        lower(trim(record:account_status::string)) as account_status,
        try_to_timestamp_tz(record:updated_at::string) as updated_at,
        _copied_at
    from source
)

select *
from typed
where user_id is not null
qualify row_number() over (
    partition by user_id order by updated_at desc nulls last, _copied_at desc
) = 1
