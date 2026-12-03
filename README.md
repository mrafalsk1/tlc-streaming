# TLC Streaming — Kafka + Spark Structured Streaming

[![CI](https://github.com/mrafalsk1/tlc-streaming/actions/workflows/ci.yml/badge.svg)](https://github.com/mrafalsk1/tlc-streaming/actions/workflows/ci.yml)

Streaming pipeline over the NYC TLC trip records: a Python producer replays the Parquet files as
events into Redpanda (Kafka API), Spark Structured Streaming validates and lands them in a Bronze
(Parquet) and a Silver layer (Postgres), and dbt models the Gold layer on top of Silver.

**Status:** the producer, the Bronze layer, the Silver layer (validation, late filter, idempotent
upsert, zone window), the Gold layer (dbt: `dim_zones`, incremental `fct_trips_stream` and the
`agg_zone_hourly` / `agg_payment_behavior` aggregates) and the metrics are running, and the pipeline
passes the restart test with zero duplicate `trip_id`. Numbers and diagrams land as they are
measured — nothing in this README is estimated.

```
Parquet TLC
   │  producer (replay in pickup_at order, rate limited)        ← implemented (replay, pacing, --dupes/--dirty/--late-seconds)
   ▼
Redpanda  topic: trips.raw (6 partitions, key = pickup_zone_id, retention 24h)
   │
   ▼
Spark Structured Streaming (10s trigger)                       ← implemented (explicit schema, checkpoint)
   ├─ Bronze: raw append Parquet  data/bronze/                 ← implemented
   └─ Silver (Postgres): validated, late-filtered, deduplicated by trip_id   ← implemented
        └─ silver.zone_demand_5min: zone x 5-minute window                    ← implemented
   │
   ▼
dbt (Gold) → dim_zones, fct_trips_stream (incremental by trip_id),
             agg_zone_hourly, agg_payment_behavior              ← implemented
```

## Running it

The short path is a 20k-event replay that drains and exits. It needs Docker, `uv`, JDK 21 and the
TLC Parquet, which the producer reads from `RAW_DIR` (default `~/projetos/tlc-elt/data/raw`, the
sibling project; `make produce RAW_DIR=<dir>` points it elsewhere — in a `tlc-elt` clone, `make up`
then `make seed` downloads the three months):

```bash
make up                                   # redpanda (9092), console (8081), postgres (5434)
make deps silver jars topic               # venv, Silver DDL, Kafka connector, trips.raw
make produce                              # 20k events at 500 ev/s (RATE=0 LIMIT=0 for the whole dataset)
make stream STREAM_ARGS=--available-now   # drains the topic into Bronze and Silver, then exits
make reconcile                            # Bronze x Silver x counters
make dbt-build                            # Gold: seed, models and data tests
```

The first `make up`, `make deps` and `make jars` need network (Docker images, PyPI and the Kafka
connector); after that the lab runs offline. The main targets:

```bash
make up      # redpanda (9092), console (8081), postgres (5434)
make deps    # python 3.12 venv + pinned requirements (uv)
make silver  # applies the Silver DDL (idempotent)
make smoke   # Spark local up on JDK 21
make jars    # downloads the Kafka connector once into jars/ (needs network; offline afterwards)
make topic   # creates trips.raw with 6 partitions
make produce # replays a 20k-event sample at 500 ev/s (RATE=0 LIMIT=0 for the full run)
make stream  # Spark consumes trips.raw into Bronze and Silver (Ctrl+C stops; STREAM_ARGS=--available-now drains and exits)
make bronze  # counts the Bronze with pyarrow, no JVM (BRONZE_ARGS=--check for nulls/repeated offsets)
make counters     # incremental Silver counters (invalid / late / duplicates / rejected)
make reconcile    # closes Bronze x Silver x counters (stop the job first)
make metrics      # throughput, latency, lag per partition and discard (JSON + markdown; after the drain)
make silver-stats # Silver row counts (rows, distinct trip_ids, invalid)
make windows      # zone window totals + the reconciliation against the valid Silver rows
make windows-backfill # rebuild zone_demand_5min from trip_events (repair; stop the job first)
make dbt-build    # Gold: seed + models + data tests (dbt on Postgres 5434)
make dbt-test     # dbt data tests only
make restart-test # kill -9 mid-stream, restart from the checkpoint and compare (destructive)
make test    # pytest of the producer and the streaming job
make lint    # ruff on producer, streaming, scripts and tests
make down    # keeps the volumes
```

`make produce DUPES=50 DIRTY=100` injects exact duplicates and invalid events (the Silver dedup and
validation proof needs them in a known amount; naturally invalid rows also exist in the TLC data and
are counted too). `LATE=1200` ends the replay with one event 20 min behind the last `event_time`,
the straggler the late filter drops once the watermark has passed it.

## Bronze

`make stream` reads `trips.raw` with an explicit schema (no `inferSchema`), adds `kafka_partition`,
`kafka_offset` and `ingested_at`, and writes append-only Parquet under
`data/bronze/ingest_date=YYYY-MM-DD/hour=HH/` — partitions in **UTC**, so the folder layout does not
depend on the machine timezone. Invalid and late events **do** land here on purpose: Bronze is the
audit and replay base, and the reconciliation starts from it. Nothing is filtered before Silver.

Measured on the 100k replay with `--dupes 50 --dirty 100`: **100,150 rows, 18 Parquet files, 0 null
`trip_id`, 100,150 distinct `(kafka_partition, kafka_offset)` pairs**. That is three micro-batches
(49,997 + 49,998 + 155): the 50k cap is a target split across the 6 partitions, so it is not an
exact batch size. Running the job again with the same checkpoint appends **nothing** — the offsets
come from the checkpoint, not from the start of the topic.

## Silver

The Silver branch runs in the same `foreachBatch`, after the Parquet write: validation, late filter
and upsert into Postgres 5434. An invalid event is **stored** with `is_valid_trip = false` (it is
data, not noise); only a row without `trip_id`, `pickup_at` or `emit_time` (PK / `NOT NULL`) — or
with a NUL in the id, which the COPY cannot carry — is counted as `rejected`.
Deduplication is the `PRIMARY KEY (trip_id)` upsert — no Spark state grows with the stream.

The late filter compares `event_time` with the watermark of the previous batch, which is the
**lowest** of the per-partition `max(event_time)` values. The replay is keyed by zone and the offset
cap is split across partitions, so they advance at different event-time rates (in an 8k batch, slice
ends differed by ~6 h); the global maximum would mark in-order rows from the slower partitions as
late. The lowest maximum is the point every input has passed. The effective tolerance is therefore
the previous batch's event-time span plus 10 minutes: with a wide batch, a genuinely late event is
only classified once the watermark has passed it — `late_dropped` is exact in the accounting, not a
promise that every out-of-order event is dropped. The limit of this single-row state is the silent
partition: a partition with no traffic for several batches is not represented in the watermark.

The per-batch result is written to `silver.batch_runs` in the same transaction, keyed by the batch's
offset ranges. A batch replayed by the checkpoint is a no-op there, so the counters never count the
same work twice; `data/state/counters.json` is the sum of that table.

The watermark lives in the database, not in the checkpoint. Deleting the Bronze checkpoint alone
replays the topic from its beginning against a watermark at the end of the data: the filter keeps
only the last 10 minutes of the data and drops the rest as late (measured: 99,364 `late_dropped` and
786 events re-entered as duplicates). A replay is only meaningful after clearing
`silver.stream_state.watermark`; then all 100,150 events land as `duplicates_dropped` and nothing in
Silver moves.

Measured on the same replay:

| Counter | Value |
|---|---|
| consumed | 100,150 |
| valid stored | 98,421 |
| invalid | 1,679 |
| late dropped | 0 |
| duplicates dropped | 50 |
| rejected | 0 |

`98,421 + 1,679 + 0 + 50 = 100,150`: the reconciliation closes. `invalid` is 1,579 naturally
invalid TLC rows plus the 100 injected dirty events. `silver.trip_events` ends with **100,100 rows
and 100,100 distinct `trip_id`** — the 50 duplicates never became rows — and a second run with the
same checkpoint changes neither Bronze, Silver nor the counters. A re-run with a fresh Bronze
checkpoint replays the same offsets: Bronze doubles by design (at-least-once), while Silver, the
counters and the zone windows stay unchanged — the ledger absorbs the replay. Timestamps keep their
contract: `pickup_at` is the naive New York wall clock (min `2002-12-31 22:59:39`, the TLC outlier;
max `2024-01-02 11:02:23`); `lag_seconds` is `ingested_at - emit_time` and depends on the backlog of
the run, so the steady-state latency numbers come with the metrics, not from this drain.

The same accounting from the raw Bronze, with the late filter exercised: a 100k replay produced
ahead of the stream (`RATE=0`) plus one event 20 min behind the last `event_time` (`LATE=1200`)
gives **100,001 Bronze pairs = 98,421 valid + 1,579 invalid + 1 late**, zero duplicates. The
straggler is in Bronze once and in Silver zero times; `make reconcile` runs the whole check and
`docs/reconciliation.md` carries the query and the measured numbers.

## Zone window

`silver.zone_demand_5min` keeps one row per `(pickup_zone_id, 5-minute window)` with `trips`,
`revenue` and `avg_duration_min`, valid trips only (`avg_duration_min` also needs a dropoff time).
Boundaries are aligned to the epoch (`date_bin`; the same boundary Spark's `window()` uses, because 5
minutes divides the hour). The batch does not aggregate the events it received: in the same
transaction as the upsert it **recomputes the windows it touched**, reading `silver.trip_events`. A
batch-local aggregate cannot be both correct and retry-safe — replacing a window's value erases the
previous batches, adding to it counts the events twice when the checkpoint replays the batch.
Recomputing from the source makes a replay a rewrite of the same numbers and lets a late event inside
the tolerance update the window it belongs to.

Two guards come with it. The window work runs under a transaction-level advisory lock: two writers
on the same window would otherwise compute the aggregate on a snapshot that does not see each other,
wait for the row lock and commit the stale number (reproduced with two transactions). And before the
commit the batch asserts that the sum of the touched windows equals the valid trips in them, so a
regression fails the batch instead of writing a wrong reconciliation. `make windows-backfill`
rebuilds the whole table from `trip_events` when a partial restore left windows behind; it produces
only windows with valid trips, while the stream also keeps a touched window that ended empty as a
`trips = 0` row — the row count can differ, the sum does not.

Measured on the 100k replay: **21,238 windows, `sum(trips) = 98,421 = count(*) where
is_valid_trip`**, no misaligned boundary. 19 touched windows have zero valid rows and stay at 0, so
the sum still closes. An independent recomputation straight from `trip_events` matched all 21,219
non-empty windows. A full replay (fresh checkpoint and a cleared watermark) left Silver, the counters
and every aggregate column of the windows unchanged (`md5` over `pickup_zone_id, window_start,
window_end, trips, revenue, avg_duration_min` identical; `updated_at` is rewritten by design and is
not an incremental marker). `make windows` runs the reconciliation.

## Restart test

`make restart-test` runs the whole check: it resets the lab (Bronze, Silver, topic), replays 100k
events, **kills the job with `kill -9`** while a micro-batch is written to Bronze and not yet
committed, restarts it from the same checkpoint and drains. The crash is timed on the Parquet
metadata (`pyarrow` poll), not on a fixed sleep, so the kill lands inside the batch on purpose.
Destructive: the target exists for this test, not for the steady-state lab.

Measured (`docs/restart-test.txt` is the report the target regenerates):

| | right after the kill | after the restart and the drain |
|---|---|---|
| checkpoint commits | `0` | `0 1 2` |
| Bronze rows / files | 99,994 / 12 | 149,996 / 24 |
| Bronze distinct `(partition, offset)` | 99,994 | 100,000 |
| Silver rows | 49,998 | 100,000 |
| `silver.batch_runs` | 1 | 3 |

The killed micro-batch (49,996 events) had finished its Parquet write and left nothing in Silver:
the batch's Postgres work is atomic, so Silver stayed at batch 0 while the Parquet stayed. On restart
the checkpoint replays that offset range, so the same 49,996 rows are appended to Bronze a second
time — `offset_duplicates = 49,996` over 100,000 distinct pairs, no event lost — while the Silver
upsert re-inserts the rows the crash rolled back, because there was no committed row to conflict
with (`duplicates_dropped = 0`).

End state: `count(*) = count(distinct trip_id) = 100,000` in Silver, `consumed = 100,000` in the
counters, 98,421 valid trips and the zone windows reconciled against them. The dedup here is the
`PRIMARY KEY (trip_id)` upsert, not the counter: the duplication stays in Bronze, the append-only
audit layer. The restart does not wait for a dead consumer to be evicted: the offsets come from
the checkpoint, not from the group — the job never joins it, so there is no membership to expire.
The timestamps of the run are in the report.

The run asserts the crash instead of assuming it: the checkpoint must stop at batch 0, the Bronze
must grow past it before the kill and the final Bronze must repeat offsets (`offset_duplicates >= 1`)
— a kill that landed between batches fails the checks. It also refuses to start with a stream job
running, since both would share the checkpoint and the `group.id`.

## Metrics

`make metrics` (run it after the drain) prints a table and writes `data/state/metrics.json`:
throughput, latency, consumer lag per partition and the discard share. Each number comes from the
layer that owns it:

- **throughput** — `silver.batch_runs` is the ledger of the micro-batches. `committed_at` is
  Postgres `now()`, the transaction start of the batch's database phase, so the span is
  **start-to-start**: the first batch's own fetch and validation stay outside the window and the
  rate is an upper bound for a short session. The script measures the last uninterrupted session
  (commits at most 60 s apart), never the whole table: averaging a 40-second drain with the hours
  of downtime between lab runs would say nothing about the stream. The rate comes from the session
  that carried the most events, so a straggler produced after the drain — one event, or two in
  consecutive triggers — cannot become the headline.
- **latency** — p50/p95 of `silver.trip_events.lag_seconds`, which is `ingested_at - emit_time`:
  the time an event spent between the producer and the **Bronze**, where `ingested_at` is stamped
  (the COPY into Postgres is outside). The percentiles cover every row in the table, not only the
  last session; they carry one-second resolution, so they land on batch boundaries.
- **lag** — `high-watermark - next offset written to Bronze`, per partition, from
  `rpk topic describe --format json`. Not from `rpk group describe`: the job resumes from the
  checkpoint and assigns the partitions directly, so it never joins the consumer group — during a
  healthy run the group reports `STATE Dead` with zero members. The Bronze position is the last
  offset the job wrote, so the lag includes at most one micro-batch. Partitions whose two sides do
  not line up are reported, never clamped into a fake zero: Bronze *ahead* of the topic means the
  offsets were reset under it, and a Bronze partition missing from the topic means the topic was
  recreated smaller.

Discard is `(invalid + late + duplicates + rejected) / consumed`, printed with the split, because
the layers differ: `invalid` is stored with `is_valid_trip = false`, while the other three never
became rows. It is cumulative for the lab, unlike the throughput: a replay of already-seen event
time inflates `late` and a replay of already-stored events inflates `duplicates`, both without any
data problem.

Measured on the full replay from an empty lab: the whole TLC dataset (9,554,778 events, January to
March 2024), six partitions, `local[2]`, 10 s trigger. The producer wrote every event with no rate
limit (`RATE=0`) — 48,064 ev/s in 199 s — so Spark drained a backlog instead of following a live
feed.

| Metric | Value |
|---|---|
| Events consumed | 9,554,778 |
| Throughput (start-to-start) | 5,007 ev/s (9,554,778 in 1,908 s, 192 micro-batches) |
| Latency p50 / p95 | 864 s / 1,628 s |
| Lag after the drain | 0 on all six partitions |
| Discard | 1.46% (139,357 invalid, 4 late, 2 duplicates, 0 rejected) |

The throughput window opens at the first batch's database phase, not at the first event read, so the
end-to-end rate of that run is lower than 5,007 ev/s. The latency is the queueing of this replay, not
a steady-state floor: Spark read the backlog in 50k-event micro-batches while the producer was far
ahead, so an event waited behind everything produced before it. The four late events and the two
duplicates are the at-least-once edges of the same run — the late filter dropped events behind the
previous batch's watermark, and the `trip_id` primary key dropped rows that were already stored —
and Silver still ends with no repeated id. `make reconcile` closes the run — 9,554,778 Bronze offset
pairs = 9,415,415 stored + 139,357 invalid + 4 late + 2 duplicates — and `dbt build` goes green on
the 9,415,415 valid trips (27 nodes, `fct_trips_stream` = 9,415,415 rows, **US$ 259,530,372.42**,
`agg_zone_hourly` = 240,699 rows).

Measured again with the producer pacing itself (`RATE=500`) instead of writing as fast as it can,
over the first 4,000,000 events of the dataset — enough to cross the January/February boundary at
2,964,625 events. Lab zeroed before the run, same six partitions, same 10 s trigger, metrics read
after the drain.

| Metric | Value |
|---|---|
| Events consumed | 4,000,000 |
| Throughput (start-to-start) | 500 ev/s (4,000,000 in 7,999 s, 801 micro-batches) |
| Latency p50 / p95 | 6.0 s / 10.0 s |
| Lag after the drain | 0 on all six partitions |
| Discard | 1.29% (51,637 invalid, 2 late, 1 duplicates, 0 rejected) |

Pacing changes what the numbers mean, so the two runs answer different questions: here the producer
follows a live feed, and an event waits for the next trigger rather than for a backlog — p50 falls
from 864 s to 6 s and the rate is the producer's, not Spark's ceiling. The 4M subset is not
comparable in total with the unthrottled replay above. `make reconcile` closes it with 4,000,000
Bronze offset pairs = 3,948,360 stored + 51,637 invalid + 2 late + 1 duplicates, the 4M topic
watermarks match the Bronze position on every partition, and an incremental `dbt build` stays green
(27 nodes) in 14 s over 3,999,997 Silver rows.

## Gold (dbt)

`make dbt-build` builds the Gold layer on Postgres 5434: the `taxi_zone_lookup` seed (265 zones, the
ids the replayed Parquet carries as pickup and dropoff zones), the `dim_zones` dimension and the
`fct_trips_stream` fact. The connection comes from environment variables (`DBT_HOST`, `DBT_PORT`,
`DBT_USER`, `DBT_PASSWORD`, `DBT_DBNAME`, `DBT_SCHEMA`) with the docker-compose defaults; the
profile has no credentials beyond those defaults.

The fact is `incremental` by `trip_id` with `merge`: a replayed batch updates a trip instead of
inserting a second row, the same idempotency Silver gets from its primary key. The model also
creates a unique index on `trip_id`, so a wrong filter fails the build instead of leaving duplicates
behind. The filter itself reads `ingested_at >= max(ingested_at)` of the target; the merge makes the
boundary rows harmless. A singular test (`assert_fct_covers_silver`) fails the build if any valid
Silver trip at or below that watermark is missing from the fact — the filter is anchored on the
target, so a row that entered Silver with an older timestamp would otherwise be skipped silently.

The two aggregates are `table` models rebuilt from the fact on every build — the tables are small, so
a plain `group by` is the cheapest way to stay consistent with the fact:

- `agg_zone_hourly` — trips, revenue, average fare and tip, and tip share per pickup zone and hour,
  joined to `dim_zones` for the borough.
- `agg_payment_behavior` — trips, share of trips, revenue, average fare and tip, and share of trips
  with a tip per TLC `payment_type`.

Two singular tests guard them: `assert_zone_hourly_grain` fails if an (hour, zone) pair repeats, and
`assert_aggs_match_fact` fails if the aggregates' sum of trips or of revenue drifts from the fact, so
a join or a filter that drops rows fails the build instead of quietly shrinking the numbers. Both were
checked by breaking the table on purpose (a duplicated row, then a deleted row) and watching the build
fail.

Measured on the 100k Silver (98,421 valid trips): the fact's first build inserted **98,421 rows**, the
second merged **7 rows** (the tail of the last batch) and the table stayed at **98,421 rows / 98,421
distinct `trip_id`**. `agg_zone_hourly` has **3,994 rows** over 235 zones and 40 distinct hours — 3,990
of those rows and 37 of those hours sit inside the replayed window; the rest are four source trips
dated 2002/2009 (busiest hour: **479 trips** in zone 79, Manhattan). `agg_payment_behavior` has **5
rows** (credit card: 68.41% of the trips, 93.0% of them with a tip; cash: 18.43%, 1 of 18,139 with a
tip). Both aggregates add up to exactly **98,421 trips** and **US$ 3,057,192.10** of revenue.
`dbt build` reports **27 nodes green** (1 seed, 4 models, 22 data tests: 2 on the Silver source, 3
singular, the rest generic). `DBT_SELECT="fct_trips_stream+" make dbt-build` rebuilds the fact and its
two aggregates (the trailing `+` selects the children too) without re-running the seed.

CI (`.github/workflows/ci.yml`) runs ruff, pytest and `dbt parse` on Python 3.12 with no database
service: the models read `silver.*`, so a `dbt build` against an empty Postgres would fail on a missing
relation. `dbt parse` checks that the project compiles (YAML, Jinja, refs), not the Postgres semantics
of the SQL; the singular tests only run against the lab database. The build stays as local evidence.

## Design decisions

| Decision | Why | Trade-off accepted |
|---|---|---|
| Redpanda instead of Kafka + Zookeeper | single binary, no JVM, starts in seconds, same Kafka API | not "official Kafka" |
| Key = `pickup_zone_id` | preserves per-zone order, which is what the zone aggregation needs | hotspot: busy zones load one partition |
| At-least-once + idempotent upsert | easy to prove; real exactly-once needs distributed transactions | replays are possible; the idempotency lives in the destination |
| Two timestamps: `event_time` (pickup) + `emit_time` (send) | the replay is historical, so pickup time cannot measure pipeline latency | producer must replay in chronological order |
| No Spark stateful dedup | 9.5M keys would grow the state store forever | dedup is the `PRIMARY KEY (trip_id)` upsert |
| Job-decided late filter | `late_dropped` is exact by construction; the zone window inherits the same filter, with no Spark watermark to maintain | one more component to maintain |
| Watermark = lowest per-partition `max(event_time)` | in a zone-keyed replay the partitions advance at different event-time rates, so the global max would drop in-order rows | the watermark moves at the slowest partition's pace |
| Counters in a DB ledger (`silver.batch_runs`) | a batch replayed by the checkpoint does not count twice; the JSON is derived from the table | one more table to keep in the DDL |
| Zone window recomputed from `trip_events` | a batch-local aggregate is neither retry-safe nor late-tolerant: replace erases the earlier batches, add counts twice on a replay | two scans per touched window (write and check), per batch; a transaction-level advisory lock serializes the window work |
| dbt incremental `merge` on `trip_id` + unique index | a Gold rebuild is idempotent by construction, on the same key Silver deduplicates on | Postgres `merge` rewrites the boundary rows on every build; no partition pruning |
| `try_to_timestamp`/`try_cast` on the Silver side | Spark 4 has ANSI on: one malformed timestamp or out-of-range amount would abort every retry of the batch | the bad value becomes NULL (and the row is flagged or rejected) instead of failing |
| Bronze keeps `event_time`/`dropoff_at` as text | the TLC timestamp is naive New York time; casting at ingest would pick a timezone silently | Silver must cast before windowing |
| Fixed consumer group id (`spark-tlc-stream`) | labels the consumer; the job assigns the partitions resolved from the checkpoint, so the group has no members during a healthy run | consumer lag cannot be read from `rpk group describe`; `make metrics` measures it from the topic high-watermarks against the Bronze position |

This is a **single-node lab, at-least-once**, not production. It is described that way everywhere,
including here.

## Limitations

- Single Redpanda node, single Spark local mode, no replication.
- Bronze is append at-least-once: a crash between the Parquet write and the checkpoint commit
  duplicates rows in Bronze by design — 49,996 rows in the restart test — and that duplication is
  measured, not hidden; the Silver converges because the upsert is idempotent.
- Synthetic `trip_id` (SHA-1 of the natural key) — the TLC dataset has no trip id.

## Next steps

- Schema Registry + Avro, Kafka Connect S3 sink, Debezium CDC.
- Compare micro-batch vs continuous processing latency.
