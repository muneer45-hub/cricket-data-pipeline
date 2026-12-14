-- Custom data test.
-- The winner of a match must be one of the two teams that played it.
-- Returns the matches that break the rule (none expected).

select
    match_id,
    team1_key,
    team2_key,
    winner_key
from {{ ref('fact_matches') }}
where winner_key is not null
  and winner_key not in (team1_key, team2_key)
