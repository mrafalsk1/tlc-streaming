-- Gold dimension: the TLC zone lookup, one row per zone_id.
-- The seed holds the same 265 zones the producer and the Silver window use (taxi_zone_lookup.csv).
select
    location_id as zone_id,
    borough,
    zone_name,
    service_zone
from {{ ref('taxi_zone_lookup') }}
