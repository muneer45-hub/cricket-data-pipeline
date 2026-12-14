-- Fact table: one row per ball bowled in the IPL.
-- This is the most detailed table of the project (its "grain" is one delivery).

with deliveries as (

    select * from {{ ref('stg_ipl_deliveries') }}

),

matches as (

    select match_id, match_date from {{ ref('stg_ipl_matches') }}

)

select
    d.delivery_id,
    d.match_id,
    to_char(m.match_date, 'YYYYMMDD')::int as date_key,
    d.season_year,
    d.innings_number,
    d.is_super_over,
    d.over_number,
    d.ball_in_over,

    bat_team.team_key   as batting_team_key,
    bowl_team.team_key  as bowling_team_key,
    batter.player_key   as batter_key,
    bowler.player_key   as bowler_key,
    non_striker.player_key as non_striker_key,

    d.runs_batter,
    d.runs_extras,
    d.runs_total,
    d.wides,
    d.noballs,
    d.byes,
    d.legbyes,
    d.penalty,
    d.is_legal_ball,

    d.is_wicket,
    d.wicket_kind,
    player_out.player_key as player_out_key

from deliveries d
left join matches m                           on d.match_id     = m.match_id
left join {{ ref('dim_team') }}   bat_team    on d.batting_team = bat_team.team_name
left join {{ ref('dim_team') }}   bowl_team   on d.bowling_team = bowl_team.team_name
left join {{ ref('dim_player') }} batter      on d.batter       = batter.player_name
left join {{ ref('dim_player') }} bowler      on d.bowler       = bowler.player_name
left join {{ ref('dim_player') }} non_striker on d.non_striker  = non_striker.player_name
left join {{ ref('dim_player') }} player_out  on d.player_out   = player_out.player_name
