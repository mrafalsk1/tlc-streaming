"""Measure the running stream: throughput, latency, consumer lag and the discard share.

Each number comes from the layer that owns it:

* **throughput** from the batch ledger (`silver.batch_runs`): `committed_at` is the wall clock each
  micro-batch ended, and the table is the sum of the batches, not of the process. The last
  uninterrupted session is the run in progress — consecutive commits at most `--gap-seconds`
  apart. Without the split, a lab that keeps the data between runs would divide a 5-second drain
  by the 4 hours that separate it from the previous one.
* **latency** from `silver.trip_events.lag_seconds` (= `ingested_at - emit_time`): how long an event
  waited between the producer and Postgres. `event_time` cannot measure this: the replay carries
  2024 data, so the difference would read ~2 years.
* **lag** from `rpk topic describe` minus the next offset written to Bronze, per partition. It is
  deliberately *not* `rpk group describe`: the job resumes from the checkpoint and assigns the
  partitions directly, so it never joins the group — the group stays empty (`STATE Dead`, zero
  members) and has nothing to report. The Bronze position is the last offset the job wrote, so the
  lag includes the current backlog plus at most one micro-batch.

The discard share is `(invalid + late + duplicates + rejected) / consumed` from the counters.
`invalid` is not deleted: it is stored with `is_valid_trip = false`; the other three never became
rows. Both the split and the total are reported, because a replay of already-seen event time
inflates `late` and would hide the natural invalid rate.

Output: a JSON file (default `data/state/metrics.json`) and Markdown tables on stdout.

Usage:
    make metrics                              # with the stream running
    uv run scripts/metrics.py --json-out -    # JSON on stdout, nothing written
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
from datetime import UTC, datetime
from pathlib import Path

import psycopg
import pyarrow.dataset as ds

# Same default as `scripts.reconcile`; importing `streaming.silver` would pull pyspark in.
DEFAULT_DSN = os.environ.get(
    "SILVER_DSN", "postgresql://stream:stream@localhost:5434/streaming"
)
DEFAULT_COUNTERS = Path("data/state/counters.json")
DEFAULT_JSON = Path("data/state/metrics.json")
DEFAULT_TOPIC = "trips.raw"


def latest_session(
    rows: list[tuple[int, datetime]], gap_seconds: float = 60.0
) -> tuple[int, float, int]:
    """``(consumed, span_seconds, batches)`` of the last uninterrupted consumption session.

    A gap wider than ``gap_seconds`` between two commits means the stream stopped in between; the
    session ends before the gap so a short run is not averaged over hours of downtime.
    """
    if not rows:
        return 0, 0.0, 0
    end = rows[-1][1]
    start = end
    consumed = rows[-1][0]
    batches = 1
    for batch_consumed, committed_at in reversed(rows[:-1]):
        if (start - committed_at).total_seconds() > gap_seconds:
            break
        start = committed_at
        consumed += batch_consumed
        batches += 1
    return consumed, (end - start).total_seconds(), batches


def silver_ledger(dsn: str, gap_seconds: float) -> dict[str, float | int | None]:
    with psycopg.connect(dsn, connect_timeout=10) as conn, conn.cursor() as cur:
        cur.execute("SET TIME ZONE 'UTC'")
        cur.execute(
            "SELECT consumed, committed_at FROM silver.batch_runs ORDER BY committed_at"
        )
        consumed, span, batches = latest_session(cur.fetchall(), gap_seconds)
        cur.execute(
            "SELECT count(*), "
            "percentile_cont(0.5) WITHIN GROUP (ORDER BY lag_seconds), "
            "percentile_cont(0.95) WITHIN GROUP (ORDER BY lag_seconds) "
            "FROM silver.trip_events WHERE lag_seconds IS NOT NULL"
        )
        rows, p50, p95 = cur.fetchone()
    return {
        "consumed": consumed,
        "seconds": span,
        "batches": batches,
        "rows": int(rows),
        "p50": None if p50 is None else float(p50),
        "p95": None if p95 is None else float(p95),
    }


def bronze_next_offsets(path: Path) -> dict[int, int]:
    """Next offset (max + 1) written per partition — where the job's Bronze position stands."""
    files = sorted(path.rglob("*.parquet"))
    if not files:
        raise SystemExit(f"no parquet in {path} — run 'make stream'")
    dataset = ds.dataset(path, format="parquet", partitioning="hive")
    table = dataset.to_table(columns=["kafka_partition", "kafka_offset"])
    grouped = table.group_by("kafka_partition").aggregate([("kafka_offset", "max")])
    return {
        int(partition): int(max_offset) + 1
        for partition, max_offset in zip(
            grouped["kafka_partition"].to_pylist(),
            grouped["kafka_offset_max"].to_pylist(),
            strict=True,
        )
    }


def topic_high_watermarks(text: str) -> dict[int, int]:
    """Parse `rpk topic describe -p`: the partition is the first column, the watermark the last."""
    watermarks: dict[int, int] = {}
    for line in text.splitlines():
        fields = line.split()
        if len(fields) < 3 or not fields[0].isdigit():
            continue
        watermarks[int(fields[0])] = int(fields[-1])
    return watermarks


def describe_topic(topic: str) -> str:
    result = subprocess.run(
        ["docker", "compose", "exec", "-T", "redpanda", "rpk", "topic", "describe", topic, "-p"],
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout


def lag_by_partition(end: dict[int, int], written: dict[int, int]) -> dict[int, int]:
    """``end - written`` clamped at zero; a partition never written owes its whole backlog."""
    return {partition: max(0, end - written.get(partition, 0)) for partition, end in sorted(end.items())}


def discard_share(counters: dict[str, int]) -> tuple[dict[str, int], float]:
    parts = {
        key: int(counters[key])
        for key in ("invalid", "late_dropped", "duplicates_dropped", "rejected")
    }
    consumed = int(counters["consumed"])
    total = sum(parts.values())
    return parts, (100.0 * total / consumed if consumed else 0.0)


def build_report(args: argparse.Namespace) -> dict:
    counters = json.loads(Path(args.counters).read_text(encoding="utf-8"))
    ledger = silver_ledger(args.dsn, args.gap_seconds)
    watermarks = topic_high_watermarks(describe_topic(args.topic))
    written = bronze_next_offsets(Path(args.dir))
    lag = lag_by_partition(watermarks, written)
    parts, pct = discard_share(counters)
    seconds = float(ledger["seconds"])
    return {
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "consumed": int(counters["consumed"]),
        "events_per_second": round(ledger["consumed"] / seconds, 2) if seconds > 0 else None,
        "session_consumed": int(ledger["consumed"]),
        "session_seconds": round(seconds, 3),
        "session_batches": int(ledger["batches"]),
        "latency_p50_seconds": ledger["p50"],
        "latency_p95_seconds": ledger["p95"],
        "silver_rows": ledger["rows"],
        "discard_pct": round(pct, 2),
        "discarded": parts,
        "lag_total": sum(lag.values()),
        "lag_max_partition": max(lag.values(), default=0),
        "lag_by_partition": {str(partition): value for partition, value in lag.items()},
        "watermarks": {str(partition): value for partition, value in watermarks.items()},
        "bronze_next_offsets": {str(partition): value for partition, value in written.items()},
        "source": "throughput from silver.batch_runs; lag from rpk topic describe minus Bronze",
    }


def render_markdown(report: dict) -> str:
    per_second = report["events_per_second"]
    throughput = (
        f"{per_second:,.0f} ev/s ({report['session_consumed']:,} in "
        f"{report['session_seconds']:.1f} s, {report['session_batches']} batches)"
        if per_second is not None
        else "n/a (a single batch has no span)"
    )
    parts = report["discarded"]
    lines = [
        "| Metric | Value |",
        "|---|---|",
        f"| Events consumed | {report['consumed']:,} |",
        f"| Throughput | {throughput} |",
        f"| Latency p50 | {format_seconds(report['latency_p50_seconds'])} |",
        f"| Latency p95 | {format_seconds(report['latency_p95_seconds'])} |",
        f"| Lag (total) | {report['lag_total']:,} |",
        f"| Lag (worst partition) | {report['lag_max_partition']:,} |",
        (
            f"| Discard | {report['discard_pct']:.2f}% — invalid {parts['invalid']:,} · "
            f"late {parts['late_dropped']:,} · duplicates {parts['duplicates_dropped']:,} · "
            f"rejected {parts['rejected']:,} |"
        ),
        "",
        "| Partition | High-watermark | Bronze next offset | Lag |",
        "|---|---|---|---|",
    ]
    for partition in sorted(report["watermarks"], key=int):
        lines.append(
            f"| {partition} | {report['watermarks'][partition]:,} | "
            f"{report['bronze_next_offsets'].get(partition, 0):,} | "
            f"{report['lag_by_partition'].get(partition, 0):,} |"
        )
    return "\n".join(lines)


def format_seconds(value: float | None) -> str:
    return "n/a" if value is None else f"{value:.2f} s"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Measure throughput, latency, lag and discard.")
    parser.add_argument("--dir", default="data/bronze")
    parser.add_argument("--counters", type=Path, default=DEFAULT_COUNTERS)
    parser.add_argument("--json-out", default=str(DEFAULT_JSON))
    parser.add_argument("--dsn", default=DEFAULT_DSN)
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument(
        "--gap-seconds",
        type=float,
        default=60.0,
        help="a pause longer than this ends the current session (default: 60)",
    )
    args = parser.parse_args(argv)

    if not args.counters.is_file():
        raise SystemExit(f"no counters at {args.counters} — run 'make stream'")

    report = build_report(args)
    print(render_markdown(report))
    if args.json_out == "-":
        print()
        print(json.dumps(report, indent=2))
    else:
        path = Path(args.json_out)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print()
        print(f"json: {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
