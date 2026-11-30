# Reconciliation — Bronze as the base

Bronze is append-only and raw: every event the stream consumed lands there, including the ones the
Silver drops (late, duplicate) or cannot store. The accounting therefore starts from Bronze, not
from the Silver tables.

## The equality

Deduplicate Bronze by `(kafka_partition, kafka_offset)` — the restart test leaves at-least-once
duplicates on purpose, so the row total is not the number of events — and the distinct pairs must
equal:

```
valid_stored + invalid + late_dropped + duplicates_dropped + rejected
```

- `valid_stored + invalid` is exactly the row count of `silver.trip_events`: an invalid event is
  stored with `is_valid_trip = false`.
- `late_dropped`, `duplicates_dropped` and `rejected` are events Bronze kept and Silver did not
  store (late filter, `PRIMARY KEY (trip_id)` conflict, missing PK/`NOT NULL`).
- `silver.zone_demand_5min` must sum to `valid_stored`.

The numbers come from `data/state/counters.json`, the sum of `silver.batch_runs` (one row per
micro-batch, keyed by its offset ranges — a retried batch does not count twice).

`make reconcile` runs every term (pyarrow on the Parquet, psycopg on Postgres), prints all of them
and fails at the end if any check mismatches. It accounts for what the stream **consumed**; it does
not prove the topic was read to the end — compare the topic end offsets (`rpk topic describe`) with
`consumed` for that.

## Measured run

From a clean lab (Bronze, checkpoint, Silver schema, counters and topic reset):

```bash
make bronze-reset
docker compose exec -T redpanda rpk topic delete trips.raw && make topic
make silver-reset
```

A recreated topic always needs `make bronze-reset` too: `(partition, offset)` is only unique inside
one topic generation, so keeping the old Bronze would merge distinct events that reused the offsets.

`make produce RATE=0 LIMIT=100000 LATE=1200` with the stream up (2026-11-30 18:40 UTC). The producer
ends the replay with one event whose `event_time` is 20 minutes behind the last real event (same
payload):

| Term | Value |
|---|---|
| Bronze rows | 100,001 (18 files, 0 repeated offsets) |
| Bronze distinct `(partition, offset)` | 100,001 |
| Silver rows (= distinct `trip_id`) | 100,000 |
| valid_stored | 98,421 |
| invalid | 1,579 |
| late_dropped | 1 |
| duplicates_dropped | 0 |
| rejected | 0 |
| `zone_demand_5min` windows / trips | 21,238 / 98,421 |

`100,001 = 98,421 + 1,579 + 1 + 0 + 0`.

The straggler (`trip_id d520501d1f0b0ba7`, `event_time 2024-01-02 10:42:23`) is in Bronze **once**
and in Silver **zero** times. Its 5-minute window (zone 236, starts 10:40) holds 24 trips — the 24
valid rows stored in it, not 25.

The replay was produced faster than the stream consumed it, so the 50k cap split it into two
prefixes and a trim: 49,996 + 49,997 + 8 events. The straggler rode the 8-event trim, 20 minutes
behind the watermark the previous batch had committed; the tolerance is 10.

That timing is part of the result: a late event is only dropped once the batch that committed the
tail has advanced the watermark past its event time. Produced ahead of the stream (`RATE=0`), the
straggler lands in a later batch; a stream that keeps up can still consume it in a batch whose
watermark has not passed it yet and store it — see the late-filter section of the README.

## The query

The Silver side (`scripts/reconcile.py`, behind `make reconcile`):

```sql
SELECT count(*), count(DISTINCT trip_id),
       count(*) FILTER (WHERE is_valid_trip),
       count(*) FILTER (WHERE NOT is_valid_trip)
FROM silver.trip_events;

SELECT count(*), COALESCE(sum(trips), 0) FROM silver.zone_demand_5min;
```

The Bronze side cannot be SQL (it is Parquet): `scripts/count_bronze.py --check` reads the row total
from the file metadata and counts the distinct `(kafka_partition, kafka_offset)` pairs with pyarrow.

The per-batch trail is `silver.batch_runs`:

```sql
SELECT batch_key, consumed, valid_stored, invalid, late_dropped, duplicates_dropped, rejected,
       committed_at
FROM silver.batch_runs ORDER BY committed_at;
```

`batch_key` is not zero-padded, so its lexical order is not the commit order; `committed_at` is.

## When the equality does not hold

- **Bronze pairs > consumed**: a batch wrote its Parquet and did not reach the Silver commit — the
  exact window the restart test kills in. The checkpoint replays the batch, so a transient mismatch
  is expected; a persistent one means the job stopped between the two writes.
- **Bronze pairs < consumed, or Silver rows > `valid_stored + invalid`**: the Bronze was deleted or
  replaced without resetting the Silver and the counters. A full replay against a stale watermark is
  the other version of this (almost everything becomes `late_dropped`).
- **Silver rows ≠ distinct `trip_id`**: a duplicate got past the `PRIMARY KEY`; that is a bug, not
  the measured at-least-once.
- **Window sum ≠ valid**: the window recompute read a different set than the upsert. The batch
  asserts this invariant before committing, so seeing it after the fact means a table was edited
  outside the job.
