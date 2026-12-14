-- Summary table: results of every team in every IPL season.

with matches as (

    select * from {{ ref('fact_matches') }}

),

team_matches as (

    -- Each match has two teams. We list it once for each team,
    -- so we can count matches and wins per team.
    select match_id, season_year, team1_key as team_key, winner_key, result
    from matches

    union all

    select match_id, season_year, team2_key as team_key, winner_key, result
    from matches

)

select
    tm.season_year,
    tm.team_key,
    t.team_name,
    count(*)::int                                                        as matches_played,
    count(*) filter (where tm.winner_key = tm.team_key)::int             as wins,
    count(*) filter (
        where tm.result = 'win' and tm.winner_key <> tm.team_key
    )::int                                                               as losses,
    count(*) filter (where tm.result <> 'win')::int                      as ties_and_no_results,
    round(
        count(*) filter (where tm.winner_key = tm.team_key) * 100.0 / count(*),
        1
    )                                                                    as win_percentage

from team_matches tm
join {{ ref('dim_team') }} t on tm.team_key = t.team_key
group by tm.season_year, tm.team_key, t.team_name
