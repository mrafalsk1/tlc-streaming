-- Every valid Silver trip at or below the fact's watermark must be in the fact.
-- The incremental filter is anchored on max(ingested_at) of the target, so a row that enters
-- Silver with an older timestamp (clock step, manual repair, a second writer) would be skipped
-- forever. This test turns that silence into a failing build; it is bounded by the watermark
-- so it does not race with the stream writing new batches.
select s.trip_id
from {{ source('silver', 'trip_events') }} as s
left join {{ ref('fct_trips_stream') }} as f
    on f.trip_id = s.trip_id
where s.is_valid_trip
  and s.ingested_at <= coalesce(
      (select max(ingested_at) from {{ ref('fct_trips_stream') }}),
      'infinity'::timestamptz
  )
  and f.trip_id is null
