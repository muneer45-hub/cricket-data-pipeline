-- Staging model for IPL deliveries (one row per ball).

with source as (

    select * from {{ source('cricsheet', 'ipl_deliveries') }}

)

select
    -- One text id per ball, built from the four columns that identify it.
    -- Example: 1082591-1-3-2  =  match 1082591, innings 1, over 3, ball 2
    match_id || '-' || innings_number || '-' || over_number || '-' || ball_in_over
                                                as delivery_id,
    match_id,
    season_year,
    innings_number,
    is_super_over,
    over_number,
    ball_in_over,

    {{ standardize_team_name('batting_team') }} as batting_team,
    {{ standardize_team_name('bowling_team') }} as bowling_team,

    batter,
    bowler,
    non_striker,

    runs_batter,
    runs_extras,
    runs_total,
    wides,
    noballs,
    byes,
    legbyes,
    penalty,

    -- A wide or a no-ball has to be bowled again, so it does not count
    -- as one of the six legal balls of an over.
    (wides = 0 and noballs = 0)                 as is_legal_ball,

    is_wicket,
    wicket_kind,
    player_out

from source
