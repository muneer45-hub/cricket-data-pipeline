-- Summary table: career batting numbers for every player.
-- Built from fact_deliveries so the dashboard does not have to scan
-- 295,000 rows every time it opens.
-- Super overs are left out, as in official statistics.

with balls as (

    select * from {{ ref('fact_deliveries') }}
    where not is_super_over

),

batting as (

    select
        batter_key                                    as player_key,
        count(distinct match_id)                      as matches,
        sum(runs_batter)                              as runs,
        -- A wide is not a ball faced by the batter; a no-ball is.
        count(*) filter (where wides = 0)             as balls_faced,
        -- Counted from the runs scored (a rare all-run four is included).
        count(*) filter (where runs_batter = 4)       as fours,
        count(*) filter (where runs_batter = 6)       as sixes
    from balls
    group by batter_key

),

dismissals as (

    -- Counted separately: the player who is out is not always the batter
    -- on strike (a non-striker can be run out).
    select
        player_out_key   as player_key,
        count(*)         as dismissals
    from balls
    where is_wicket
      and wicket_kind not in ('retired hurt', 'retired not out')
    group by player_out_key

)

select
    b.player_key,
    p.player_name,
    b.matches::int                               as matches,
    b.runs::int                                  as runs,
    b.balls_faced::int                           as balls_faced,
    b.fours::int                                 as fours,
    b.sixes::int                                 as sixes,
    coalesce(d.dismissals, 0)::int               as dismissals,

    -- nullif(..., 0) turns a zero into NULL, so we never divide by zero.
    round(b.runs::numeric / nullif(d.dismissals, 0), 2)          as batting_average,
    round(b.runs * 100.0 / nullif(b.balls_faced, 0), 2)          as strike_rate

from batting b
join      {{ ref('dim_player') }} p on b.player_key = p.player_key
left join dismissals d              on b.player_key = d.player_key
