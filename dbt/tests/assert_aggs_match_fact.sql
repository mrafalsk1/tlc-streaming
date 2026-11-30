-- Both aggregates are rebuilt from the fact, so their totals must equal it exactly: the sum of
-- trips is the fact's row count and the sum of revenue is the fact's total_amount. A join or a
-- filter that drops (or duplicates) rows fails here instead of shrinking the numbers silently.
with fact as (
    select count(*) as trips, sum(total_amount) as revenue
    from {{ ref('fct_trips_stream') }}
),

by_zone as (
    select sum(trips) as trips, sum(revenue) as revenue
    from {{ ref('agg_zone_hourly') }}
),

by_payment as (
    select sum(trips) as trips, sum(revenue) as revenue
    from {{ ref('agg_payment_behavior') }}
)

select
    'agg_zone_hourly' as model,
    f.trips - z.trips as trips_diff,
    f.revenue - z.revenue as revenue_diff
from fact as f
cross join by_zone as z
where f.trips <> z.trips
   or f.revenue is distinct from z.revenue

union all

select
    'agg_payment_behavior' as model,
    f.trips - p.trips as trips_diff,
    f.revenue - p.revenue as revenue_diff
from fact as f
cross join by_payment as p
where f.trips <> p.trips
   or f.revenue is distinct from p.revenue
