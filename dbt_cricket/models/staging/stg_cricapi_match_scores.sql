-- Staging model for CricAPI innings scores (one row per innings).

with source as (

    select * from {{ source('cricapi', 'match_scores') }}

)

select
    match_id,
    inning,
    runs,
    wickets,
    overs

from source
