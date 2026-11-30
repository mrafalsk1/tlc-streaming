-- Gold fact: one row per valid trip from the streaming Silver layer, keyed by trip_id.
-- Incremental by trip_id: the merge is the same idempotency guarantee Silver gets from its
-- primary key, so a replayed batch updates a trip instead of counting it twice.
-- on_schema_change='fail' on purpose: a new column is a conscious full refresh, never a silent alter.
{{ config(
    materialized='incremental',
    unique_key='trip_id',
    incremental_strategy='merge',
    on_schema_change='fail',
    post_hook=[
        "create unique index if not exists fct_trips_stream_trip_id_idx on {{ this }} (trip_id)",
        "create index if not exists fct_trips_stream_pickup_at_idx on {{ this }} (pickup_at)"
    ]
) }}

select
    trip_id,
    pickup_at,
    dropoff_at,
    pickup_zone_id,
    dropoff_zone_id,
    fare_amount,
    tip_amount,
    total_amount,
    payment_type,
    event_time,
    emit_time,
    ingested_at,
    lag_seconds
from {{ source('silver', 'trip_events') }}
where is_valid_trip
{% if is_incremental() %}
  -- Only what arrived after the last build; the merge makes the boundary rows harmless.
  and ingested_at >= (select coalesce(max(ingested_at), '1970-01-01 00:00:00+00'::timestamptz) from {{ this }})
{% endif %}
