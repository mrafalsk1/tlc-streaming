-- The zone-hour aggregate must hold exactly one row per (hour, zone). That grain is what the
-- consumers join on, so a change in the group by that splits rows shows up here.
select pickup_hour, pickup_zone_id, count(*) as rows_per_grain
from {{ ref('agg_zone_hourly') }}
group by 1, 2
having count(*) > 1
