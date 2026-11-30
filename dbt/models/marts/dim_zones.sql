-- Gold dimension: the TLC zone lookup, one row per zone_id.
-- The replayed Parquet carries these ids as PULocationID/DOLocationID; this dimension is what the
-- Gold tables join against (the stream itself never reads the lookup).
{{ config(materialized='table') }}

select
    location_id as zone_id,
    borough,
    zone_name,
    service_zone
from {{ ref('taxi_zone_lookup') }}
