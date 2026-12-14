-- Venue dimension: one row per ground.

with venues as (

    select
        venue_name,
        -- Some matches have no city in the source. max() ignores NULLs,
        -- so we get the city from any match where it is filled in.
        max(city) as city
    from {{ ref('stg_ipl_matches') }}
    where venue_name is not null
    group by venue_name

)

select
    row_number() over (order by venue_name)::int as venue_key,
    venue_name,
    city

from venues
