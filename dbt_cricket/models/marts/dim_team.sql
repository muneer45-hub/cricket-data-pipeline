-- Team dimension: one row per IPL team.

with teams as (

    select team1 as team_name from {{ ref('stg_ipl_matches') }}
    union                       -- "union" (without "all") removes duplicates
    select team2 as team_name from {{ ref('stg_ipl_matches') }}

)

select
    -- Surrogate key: a simple number we generate ourselves.
    -- Fact tables join on this instead of the long team name.
    row_number() over (order by team_name)::int as team_key,
    team_name

from teams
where team_name is not null
