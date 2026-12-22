-- Promo rules. Codes arrive in mixed case ('save20'), so they're upper-cased
-- to join to orders and app events. Campaign names don't match their values
-- (VIP25 = 5 off): always use discount_type/discount_value, never the name.
select
    trim(record:campaign_promo_id::string) as campaign_promo_id,
    trim(record:campaign_name::string) as campaign_name,
    upper(trim(record:promo_code::string)) as promo_code,
    lower(trim(record:discount_type::string)) as discount_type,
    {{ parse_number('record:discount_value') }} as discount_value,
    {{ parse_number('record:min_order_subtotal') }} as min_order_subtotal,
    {{ parse_date('record:start_date') }} as start_date,
    {{ parse_date('record:end_date') }} as end_date,
    case
        when upper(trim(record:target_city::string)) = 'ALL' then null
        else initcap(trim(record:target_city::string))
    end as target_city,  -- null = all cities
    _copied_at
from {{ source('sheets', 'sheets_promo_campaigns') }}
where nullif(trim(record:promo_code::string), '') is not null
