-- Gold aggregate: how each payment type behaves, rebuilt from the fact on every build.
-- `payment_type` keeps the TLC codes (1 credit card, 2 cash, 3 no charge, 4 dispute, 0 flex fare).
-- A non-null code outside that set fails the accepted_values test on the fact; a NULL payment_type
-- fails the not_null here (accepted_values alone ignores NULL).
-- Shares and rates are fractions in [0, 1], not percentages; a NULL tip counts as no tip, and
-- `trips_with_tip` keeps the count visible when the rate rounds to zero.
{{ config(materialized='table') }}

select
    payment_type,
    count(*) as trips,
    round(1.0 * count(*) / sum(count(*)) over (), 4) as trip_share,
    sum(total_amount) as revenue,
    avg(fare_amount)::numeric(10, 2) as avg_fare_amount,
    avg(tip_amount)::numeric(10, 2) as avg_tip_amount,
    count(*) filter (where tip_amount > 0) as trips_with_tip,
    avg(case when tip_amount > 0 then 1.0 else 0.0 end)::numeric(4, 3) as tip_rate
from {{ ref('fct_trips_stream') }}
group by payment_type
