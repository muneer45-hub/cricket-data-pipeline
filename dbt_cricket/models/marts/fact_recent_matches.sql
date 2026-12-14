-- Fact table: one row per current or recent match from CricAPI.
-- This is a separate subject area from the IPL tables: the matches and teams
-- are different, so it only shares the date dimension with them.
-- The data is a snapshot as of the last pipeline run (see loaded_at).

with matches as (

    select * from {{ ref('stg_cricapi_matches') }}

),

scores as (

    -- Combine the innings of a match into one line of text, for example:
    -- "nepal women u19 Inning 1: 107/5 (20.0) | uae women u19 Inning 1: 54/10 (19.4)"
    select
        match_id,
        count(*)::int    as innings_played,
        sum(runs)::int   as total_runs,
        string_agg(
            inning || ': ' || runs || '/' || wickets || ' (' || overs || ')',
            ' | '
            order by inning
        )                as score_summary
    from {{ ref('stg_cricapi_match_scores') }}
    group by match_id

)

select
    m.match_id,
    m.series_id,
    to_char(m.match_date, 'YYYYMMDD')::int as date_key,
    m.match_datetime,
    m.match_name,
    m.match_type,
    m.team1,
    m.team2,
    m.venue,
    m.status,
    m.match_started,
    m.match_ended,

    case
        when m.match_ended   then 'Finished'
        when m.match_started then 'In progress'
        else 'Not started'
    end                                   as match_state,

    coalesce(s.innings_played, 0)         as innings_played,
    s.total_runs,
    s.score_summary,
    m.loaded_at

from matches m
left join scores s on m.match_id = s.match_id
