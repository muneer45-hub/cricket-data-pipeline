-- Fact table: one row per IPL match.
-- Text values (team names, venue, player) are replaced by the keys of the
-- dimension tables. That is what makes this a star schema.

with matches as (

    select * from {{ ref('stg_ipl_matches') }}

)

select
    m.match_id,
    to_char(m.match_date, 'YYYYMMDD')::int as date_key,
    m.season_year,
    m.match_number,
    m.stage,

    v.venue_key,
    t1.team_key   as team1_key,
    t2.team_key   as team2_key,
    tw.team_key   as toss_winner_key,
    m.toss_decision,
    w.team_key    as winner_key,       -- NULL when there is no winner

    m.result,                          -- win / tie / no result
    m.win_by_runs,
    m.win_by_wickets,
    m.method,                          -- e.g. D/L for rain-affected matches
    p.player_key  as player_of_match_key

from matches m
left join {{ ref('dim_venue') }}  v  on m.venue_name      = v.venue_name
left join {{ ref('dim_team') }}   t1 on m.team1           = t1.team_name
left join {{ ref('dim_team') }}   t2 on m.team2           = t2.team_name
left join {{ ref('dim_team') }}   tw on m.toss_winner     = tw.team_name
left join {{ ref('dim_team') }}   w  on m.winner          = w.team_name
left join {{ ref('dim_player') }} p  on m.player_of_match = p.player_name
