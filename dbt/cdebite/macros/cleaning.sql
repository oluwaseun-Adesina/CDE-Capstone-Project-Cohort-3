{#- Parse a text timestamp that may arrive in several formats. Unparseable -> null. -#}
{% macro parse_timestamp(expr) -%}
    coalesce(
        try_to_timestamp_ntz(trim({{ expr }}::string), 'YYYY-MM-DD HH24:MI:SS'),
        try_to_timestamp_ntz(trim({{ expr }}::string), 'YYYY-MM-DD HH24:MI'),
        try_to_timestamp_ntz(trim({{ expr }}::string), 'YYYY-MM-DD"T"HH24:MI:SS'),
        try_to_timestamp_ntz(trim({{ expr }}::string), 'DD/MM/YYYY HH24:MI:SS'),
        try_to_timestamp_ntz(trim({{ expr }}::string), 'DD/MM/YYYY HH24:MI'),
        try_to_timestamp_ntz(trim({{ expr }}::string))
    )
{%- endmacro %}

{% macro parse_date(expr) -%}
    coalesce(
        try_to_date(trim({{ expr }}::string), 'YYYY-MM-DD'),
        try_to_date(trim({{ expr }}::string), 'DD/MM/YYYY'),
        try_to_date(trim({{ expr }}::string), 'MM/DD/YYYY'),
        try_to_date(trim({{ expr }}::string))
    )
{%- endmacro %}

{#- '#C2C37A5D-...' -> 'c2c37a5d-...' so sheet IDs join to Supabase UUIDs. -#}
{% macro clean_id(expr) -%}
    nullif(lower(ltrim(trim({{ expr }}::string), '#')), '')
{%- endmacro %}

{% macro clean_email(expr) -%}
    nullif(lower(trim({{ expr }}::string)), '')
{%- endmacro %}

{#- Convert a TIMESTAMP_TZ to Lisbon local wall-clock time (TIMESTAMP_NTZ), so it
    can be compared with the sheets, which are written in Lisbon local time. -#}
{% macro to_business_tz(expr) -%}
    convert_timezone('{{ var("business_timezone") }}', {{ expr }})::timestamp_ntz
{%- endmacro %}

{#- Number stored as text, possibly with spaces, currency signs or a decimal comma. -#}
{% macro parse_number(expr) -%}
    try_to_decimal(
        replace(regexp_replace(trim({{ expr }}::string), '[^0-9,.-]', ''), ',', '.'),
        18, 4
    )
{%- endmacro %}
