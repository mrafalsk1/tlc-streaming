-- Gold aggregate: demand per pickup zone and hour, rebuilt from the fact on every build.
-- Full refresh on purpose: the table is small, and a plain `group by` is the cheapest way to stay
-- consistent with the fact. The singular test `assert_aggs_match_fact` keeps the totals equal to
-- it, so a join that drops rows fails the build instead of shrinking the numbers quietly.
{{ config(materialized='table') }}

select
    date_trunc('hour', t.pickup_at) as pickup_hour,
    t.pickup_zone_id,
    z.borough,
    count(*) as trips,
    sum(t.total_amount) as revenue,
    avg(t.fare_amount)::numeric(10, 2) as avg_fare_amount,
    avg(t.tip_amount)::numeric(10, 2) as avg_tip_amount,
    sum(t.tip_amount) / nullif(sum(t.total_amount), 0) as tip_share
from {{ ref('fct_trips_stream') }} as t
left join {{ ref('dim_zones') }} as z
    on z.zone_id = t.pickup_zone_id
group by 1, 2, 3
