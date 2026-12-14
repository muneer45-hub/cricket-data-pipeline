-- Staging model for IPL matches.
-- Light cleaning only: standard team names and a tidy venue name.

with source as (

    select * from {{ source('cricsheet', 'ipl_matches') }}

)

select
    match_id,
    season,
    season_year,
    match_date,
    event_name,
    match_number,
    stage,

    -- The same ground is written several ways, e.g.
    -- "Wankhede Stadium" and "Wankhede Stadium, Mumbai".
    -- Keeping only the part before the first comma removes most duplicates.
    trim(split_part(venue, ',', 1))            as venue_name,
    city,

    {{ standardize_team_name('team1') }}       as team1,
    {{ standardize_team_name('team2') }}       as team2,
    {{ standardize_team_name('toss_winner') }} as toss_winner,
    toss_decision,
    {{ standardize_team_name('winner') }}      as winner,
    result,
    win_by_runs,
    win_by_wickets,
    method,
    player_of_match

from source
