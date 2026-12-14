-- Summary table: career bowling numbers for every player.
-- Super overs are left out, as in official statistics.

with balls as (

    select * from {{ ref('fact_deliveries') }}
    where not is_super_over

),

bowling as (

    select
        bowler_key                                    as player_key,
        count(distinct match_id)                      as matches,
        count(*) filter (where is_legal_ball)         as legal_balls,
        -- Byes and leg-byes are not charged to the bowler.
        sum(runs_batter + wides + noballs)            as runs_conceded,
        -- Run outs and retirements are not credited to the bowler.
        count(*) filter (
            where is_wicket
              and wicket_kind not in (
                  'run out', 'retired hurt', 'retired out',
                  'retired not out', 'obstructing the field'
              )
        )                                             as wickets
    from balls
    group by bowler_key

)

select
    b.player_key,
    p.player_name,
    b.matches::int                                as matches,
    b.legal_balls::int                            as balls_bowled,
    b.runs_conceded::int                          as runs_conceded,
    b.wickets::int                                as wickets,

    -- Economy = runs conceded per over (6 legal balls)
    round(b.runs_conceded * 6.0 / nullif(b.legal_balls, 0), 2)     as economy,
    -- Average = runs conceded per wicket
    round(b.runs_conceded::numeric / nullif(b.wickets, 0), 2)      as bowling_average,
    -- Strike rate = balls bowled per wicket
    round(b.legal_balls::numeric / nullif(b.wickets, 0), 2)        as bowling_strike_rate

from bowling b
join {{ ref('dim_player') }} p on b.player_key = p.player_key
