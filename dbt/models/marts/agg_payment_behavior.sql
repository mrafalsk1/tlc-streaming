-- Gold aggregate: how each payment type behaves, rebuilt from the fact on every build.
-- `payment_type` keeps the TLC codes (1 credit card, 2 cash, 3 no charge, 4 dispute, 0 flex fare);
-- the accepted_values test on the fact fails the build if a code outside that set ever appears.
{{ config(materialized='table') }}

select
    payment_type,
    count(*) as trips,
    round(100.0 * count(*) / sum(count(*)) over (), 2) as pct_of_trips,
    sum(total_amount) as revenue,
    avg(fare_amount)::numeric(10, 2) as avg_fare_amount,
    avg(tip_amount)::numeric(10, 2) as avg_tip_amount,
    avg(case when tip_amount > 0 then 1.0 else 0.0 end)::numeric(4, 3) as pct_trips_with_tip
from {{ ref('fct_trips_stream') }}
group by payment_type
