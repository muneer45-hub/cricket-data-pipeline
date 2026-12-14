-- Date dimension: one row per calendar day.
-- Shared by both subject areas (IPL history and recent matches),
-- which makes it a "conformed dimension".

with all_dates as (

    select match_date from {{ ref('stg_ipl_matches') }}
    union all
    select match_date from {{ ref('stg_cricapi_matches') }}

),

bounds as (

    select
        min(match_date) as first_date,
        max(match_date) as last_date
    from all_dates

),

calendar as (

    -- generate_series creates every day between the first and last match
    select generate_series(first_date, last_date, interval '1 day')::date as full_date
    from bounds

)

select
    to_char(full_date, 'YYYYMMDD')::int          as date_key,   -- e.g. 20170405
    full_date,
    extract(year from full_date)::int            as year,
    extract(month from full_date)::int           as month,
    trim(to_char(full_date, 'Month'))            as month_name,
    extract(day from full_date)::int             as day,
    extract(isodow from full_date)::int          as day_of_week, -- 1 = Monday
    trim(to_char(full_date, 'Day'))              as day_name,
    extract(isodow from full_date) in (6, 7)     as is_weekend

from calendar
