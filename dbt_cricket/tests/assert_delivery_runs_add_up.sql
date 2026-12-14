-- Custom data test.
-- On every ball: total runs = runs off the bat + extras.
-- A dbt test passes when the query returns no rows,
-- so this selects the rows that break the rule.

select
    delivery_id,
    runs_batter,
    runs_extras,
    runs_total
from {{ ref('fact_deliveries') }}
where runs_total <> runs_batter + runs_extras
