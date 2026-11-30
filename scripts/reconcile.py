"""Close the streaming accounting from the raw Bronze to the Silver counters.

The Bronze is the source of truth: every event the stream consumed is there, including the ones the
Silver dropped (late, duplicate) or could not store. The count is **deduplicated by
``(kafka_partition, kafka_offset)``** — the restart test leaves at-least-once duplicates on purpose,
so the row total is not the number of events.

The equality that must hold:

    bronze offset pairs = valid_stored + invalid + late_dropped + duplicates_dropped + rejected

with ``valid_stored + invalid`` being exactly the rows in ``silver.trip_events`` (invalid events are
stored with the flag) and the zone window summing to the valid ones. The check is about what the
stream **consumed**: it does not prove the topic was read to the end (compare the end offsets with
`rpk topic describe` for that).

Usage:
    make reconcile          # with the stream stopped (a batch mid-write fails the accounting)
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

import psycopg
import pyarrow.dataset as ds

# Same default as `streaming.silver`; importing it would pull pyspark into a script that is meant to
# run in under a second.
DEFAULT_DSN = os.environ.get(
    "SILVER_DSN", "postgresql://stream:stream@localhost:5434/streaming"
)
DEFAULT_COUNTERS = Path("data/state/counters.json")
COUNTER_FIELDS = (
    "consumed",
    "valid_stored",
    "invalid",
    "late_dropped",
    "duplicates_dropped",
    "rejected",
)


def bronze_counts(path: Path) -> tuple[int, int, int, int]:
    """``(rows, distinct offsets, repeated rows, files)`` of the raw Bronze."""
    files = sorted(path.rglob("*.parquet"))
    if not files:
        raise SystemExit(f"no parquet in {path} — run 'make stream'")
    dataset = ds.dataset(path, format="parquet", partitioning="hive")
    rows = dataset.count_rows()
    positions = (
        dataset.to_table(columns=["kafka_partition", "kafka_offset"])
        .to_pandas()
        .drop_duplicates()
    )
    return rows, len(positions), rows - len(positions), len(files)


def silver_counts(dsn: str) -> dict[str, int]:
    with psycopg.connect(dsn, connect_timeout=10) as conn, conn.cursor() as cur:
        cur.execute("SET TIME ZONE 'UTC'")
        cur.execute(
            "SELECT count(*), count(DISTINCT trip_id), "
            "count(*) FILTER (WHERE is_valid_trip), "
            "count(*) FILTER (WHERE NOT is_valid_trip) "
            "FROM silver.trip_events"
        )
        rows, distinct, valid, invalid = cur.fetchone()
        cur.execute(
            "SELECT count(*), COALESCE(sum(trips), 0) FROM silver.zone_demand_5min"
        )
        windows, window_trips = cur.fetchone()
        cur.execute("SELECT count(*) FROM silver.batch_runs")
        batches = cur.fetchone()[0]
    return {
        "rows": int(rows),
        "distinct": int(distinct),
        "valid": int(valid),
        "invalid": int(invalid),
        "windows": int(windows),
        "window_trips": int(window_trips),
        "batches": int(batches),
    }


def check_terms(
    pairs: int, silver: dict[str, int], counters: dict[str, int]
) -> list[tuple[str, int, int]]:
    """The equality broken into ``(label, got, expected)``, without touching Bronze or Postgres."""
    stored = counters["valid_stored"] + counters["invalid"]
    dropped = (
        counters["late_dropped"]
        + counters["duplicates_dropped"]
        + counters["rejected"]
    )
    return [
        ("bronze offset pairs = counters consumed", pairs, counters["consumed"]),
        ("silver rows = valid_stored + invalid", silver["rows"], stored),
        ("silver valid rows = valid_stored", silver["valid"], counters["valid_stored"]),
        ("silver invalid rows = invalid", silver["invalid"], counters["invalid"]),
        (
            "consumed = stored + late + duplicates + rejected",
            counters["consumed"],
            stored + dropped,
        ),
        ("silver rows = distinct trip_id (zero duplicates)", silver["rows"], silver["distinct"]),
        ("window sum = valid stored trips", silver["window_trips"], silver["valid"]),
    ]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Reconcile the Bronze (raw) with the Silver and the counters."
    )
    parser.add_argument("--dir", default="data/bronze")
    parser.add_argument("--counters", type=Path, default=DEFAULT_COUNTERS)
    parser.add_argument("--dsn", default=DEFAULT_DSN)
    args = parser.parse_args(argv)

    if not args.counters.is_file():
        raise SystemExit(f"no counters at {args.counters} — run 'make stream'")

    counters = json.loads(args.counters.read_text(encoding="utf-8"))
    missing = [field for field in COUNTER_FIELDS if field not in counters]
    if missing:
        raise SystemExit(f"counters at {args.counters} lack: {', '.join(missing)}")

    bronze_rows, pairs, bronze_dupes, files = bronze_counts(Path(args.dir))
    silver = silver_counts(args.dsn)

    print(
        f"bronze: rows={bronze_rows} files={files} "
        f"offset_pairs={pairs} repeated_rows={bronze_dupes}"
    )
    print(
        f"silver: rows={silver['rows']} distinct_trip_id={silver['distinct']} "
        f"valid={silver['valid']} invalid={silver['invalid']}"
    )
    print(
        f"        windows={silver['windows']} window_trips={silver['window_trips']} "
        f"batches={silver['batches']}"
    )
    print("counters: " + " ".join(f"{key}={counters[key]}" for key in COUNTER_FIELDS))
    print()

    checks = check_terms(pairs, silver, counters)
    failed = 0
    for label, got, expected in checks:
        if got == expected:
            print(f"PASS  {label} ({got} = {expected})")
        else:
            print(f"FAIL  {label} (got {got}, expected {expected})")
            failed += 1

    print()
    if failed:
        print(f"VERDICT: FAIL — {failed} check(s) failed.")
        return 1
    print(
        f"VERDICT: PASS — {pairs} events consumed, {silver['rows']} rows stored and accounted for."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
