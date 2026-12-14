-- Staging model for CricAPI matches (current and recent matches).

with source as (

    select * from {{ source('cricapi', 'matches') }}

)

select
    match_id,
    series_id,
    match_name,
    upper(match_type)   as match_type,     -- t20 -> T20, odi -> ODI
    status,
    venue,
    match_date,
    match_datetime,
    team1,
    team2,
    match_started,
    match_ended,
    loaded_at

from source
