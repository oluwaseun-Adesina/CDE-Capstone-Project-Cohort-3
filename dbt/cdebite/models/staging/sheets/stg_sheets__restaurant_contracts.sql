-- Effective-dated commission terms (already SCD2-shaped: effective_from/to).
-- 2099-12-31 means "still in force". onboarding_fee is one-off, not per order.
select
    trim(record:contract_id::string) as contract_id,
    {{ clean_id('record:restaurant_id') }} as restaurant_id,
    {{ parse_number('record:commission_pct') }} / 100 as commission_rate,
    {{ parse_number('record:onboarding_fee') }} as onboarding_fee,
    {{ parse_date('record:effective_from') }} as effective_from,
    {{ parse_date('record:effective_to') }} as effective_to,
    {{ parse_date('record:effective_to') }} >= '2099-01-01'::date as is_current,
    _copied_at
from {{ source('sheets', 'sheets_restaurant_contracts') }}
where nullif(trim(record:contract_id::string), '') is not null
