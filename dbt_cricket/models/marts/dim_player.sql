-- Player dimension: one row per player who appears in the IPL data.
-- A player can show up as a batter, bowler, non-striker, dismissed player
-- or player of the match, so we collect the names from all of those columns.

with players as (

    select batter      as player_name from {{ ref('stg_ipl_deliveries') }}
    union
    select bowler      as player_name from {{ ref('stg_ipl_deliveries') }}
    union
    select non_striker as player_name from {{ ref('stg_ipl_deliveries') }}
    union
    select player_out  as player_name from {{ ref('stg_ipl_deliveries') }}
    union
    select player_of_match as player_name from {{ ref('stg_ipl_matches') }}

)

select
    row_number() over (order by player_name)::int as player_key,
    player_name

from players
where player_name is not null
