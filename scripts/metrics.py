"""Measure the running stream: throughput, latency, consumer lag and the discard share.

Each number comes from the layer that owns it:

* **throughput** from the batch ledger (`silver.batch_runs`). `committed_at` is `now()`, the
  transaction start of the batch's database phase, so the span runs **start-to-start**: from the
  first batch's database phase to the last one's. The first batch's own fetch, validation and count
  stay outside the window, which makes the rate an upper bound for a short session (the longer the
  session, the smaller the distortion). The span only covers the last **uninterrupted session**
  (commits at most `--gap-seconds` apart): averaging a 40-second drain with the hours of downtime
  between lab runs would say nothing about the stream. The rate comes from the session that carried
  the most events: a straggler produced after the drain — one event, or two in consecutive triggers
  — must not become the headline.
* **latency** from `silver.trip_events.lag_seconds` (= `ingested_at - emit_time`): how long an event
  waited between the producer and the **Bronze** (that is where `ingested_at` is stamped; the COPY
  into Postgres is outside). `event_time` cannot measure this: the replay carries 2024 data. The
  percentiles cover every row in the table, not only the last session; with a clean lab that is the
  same population. `lag_seconds` has one-second resolution, so p50/p95 land on batch boundaries.
* **lag** from `rpk topic describe --format json` minus the next offset written to Bronze, per
  partition. It is deliberately *not* `rpk group describe`: the job resumes from the checkpoint and
  assigns the partitions directly, so it never joins the group — the group stays empty (`STATE Dead`,
  zero members) and has nothing to report. The Bronze position is the last offset the job wrote, so
  the lag includes the current backlog plus at most one micro-batch. Partitions whose two sides do
  not line up are reported, not clamped away: Bronze *ahead* of the topic means the offsets were
  reset under it (a fresh topic without `make bronze-reset`), and a Bronze partition absent from the
  topic means the topic was recreated smaller.

The discard share is `(invalid + late + duplicates + rejected) / consumed` from the counters.
`invalid` is not deleted: it is stored with `is_valid_trip = false`; the other three never became
rows. Both the split and the total are reported, because a replay of already-seen event time
inflates `late` and a replay of already-stored events inflates `duplicates` — both without any data
problem. The counters are cumulative for the lab; the throughput above is not.

Run it with the stream **drained**: with the job consuming, the ledger, the percentiles and the
topic are read at three different instants. Output: a JSON file (default `data/state/metrics.json`)
and Markdown tables on stdout.

Usage:
    make metrics                              # after the drain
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
DEFAULT_GAP_SECONDS = 60.0
COUNTER_FIELDS = (
    "consumed",
    "invalid",
    "late_dropped",
    "duplicates_dropped",
    "rejected",
)
Batch = tuple[int, datetime]


def split_sessions(rows: list[Batch], gap_seconds: float) -> list[list[Batch]]:
    """Split the ledger into sessions: a pause longer than ``gap_seconds`` ends one.

    The boundary is time, not process identity: a restart faster than the gap merges two runs.
    """
    sessions: list[list[Batch]] = []
    for batch in rows:
        if sessions and (batch[1] - sessions[-1][-1][1]).total_seconds() <= gap_seconds:
            sessions[-1].append(batch)
        else:
            sessions.append([batch])
    return sessions


def session_totals(session: list[Batch]) -> tuple[int, float, int]:
    """``(consumed, span_seconds, batches)`` of one session; a single batch has no span."""
    if not session:
        return 0, 0.0, 0
    consumed = sum(batch_consumed for batch_consumed, _ in session)
    span = (session[-1][1] - session[0][1]).total_seconds()
    return consumed, span, len(session)


def measurable_session(rows: list[Batch], gap_seconds: float) -> tuple[int, float, int]:
    """The session that carried the most events, not the last one at any price.

    A straggler produced after the drain — one event, or two in consecutive triggers — is a session
    with a span and would otherwise become the headline rate. Ties keep the most recent session.
    """
    sessions = split_sessions(rows, gap_seconds)
    best: tuple[int, float, int] | None = None
    for session in reversed(sessions):
        totals = session_totals(session)
        if totals[1] > 0 and (best is None or totals[0] > best[0]):
            best = totals
    if best is not None:
        return best
    return session_totals(sessions[-1]) if sessions else (0, 0.0, 0)


def silver_ledger(dsn: str, gap_seconds: float) -> dict[str, float | int | None]:
    try:
        with psycopg.connect(dsn, connect_timeout=10) as conn, conn.cursor() as cur:
            cur.execute("SET TIME ZONE 'UTC'")
            cur.execute(
                "SELECT consumed, committed_at FROM silver.batch_runs ORDER BY committed_at"
            )
            consumed, span, batches = measurable_session(cur.fetchall(), gap_seconds)
            cur.execute(
                "SELECT count(*), "
                "percentile_cont(0.5) WITHIN GROUP (ORDER BY lag_seconds), "
                "percentile_cont(0.95) WITHIN GROUP (ORDER BY lag_seconds) "
                "FROM silver.trip_events WHERE lag_seconds IS NOT NULL"
            )
            rows, p50, p95 = cur.fetchone()
    except psycopg.OperationalError as error:
        raise SystemExit(f"cannot reach Postgres at {dsn}: {error}") from error
    return {
        "consumed": consumed,
        "seconds": span,
        "batches": batches,
        "rows": int(rows),
        "p50": None if p50 is None else float(p50),
        "p95": None if p95 is None else float(p95),
    }


def read_counters(path: Path) -> dict[str, int]:
    try:
        counters = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as error:
        raise SystemExit(f"{path} is not valid JSON: {error}") from error
    missing = [field for field in COUNTER_FIELDS if field not in counters]
    if missing:
        raise SystemExit(f"counters at {path} lack: {', '.join(missing)} — run 'make stream'")
    return counters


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


def topic_watermarks(text: str) -> dict[int, int]:
    """Partition -> high-watermark from `rpk topic describe --format json`.

    JSON instead of the `-p` table: the columns are named, so a new column cannot shift the number
    that gets read. The parsed count must match the `PARTITIONS` of the same summary — a silently
    dropped row would turn a backlog into a healthy zero.
    """
    try:
        payload = json.loads(text)
    except json.JSONDecodeError as error:
        raise SystemExit(f"rpk topic describe is not JSON: {text.strip()[:200]!r}") from error
    if not isinstance(payload, list) or not payload or not isinstance(payload[0], dict):
        raise SystemExit(f"unexpected rpk topic describe output: {text.strip()[:200]!r}")
    described = payload[0]
    watermarks = {
        int(entry["partition"]): int(entry["high_watermark"])
        for entry in described.get("partitions") or []
    }
    if not watermarks:
        raise SystemExit("rpk topic describe reported no partition")
    declared = (described.get("summary") or {}).get("partitions")
    if declared is not None and len(watermarks) != int(declared):
        raise SystemExit(
            f"rpk topic describe declared {declared} partitions but listed {len(watermarks)}"
        )
    return watermarks


def describe_topic(topic: str) -> str:
    try:
        result = subprocess.run(
            [
                "docker",
                "compose",
                "exec",
                "-T",
                "redpanda",
                "rpk",
                "topic",
                "describe",
                topic,
                "-p",
                "--format",
                "json",
            ],
            capture_output=True,
            text=True,
            check=True,
            timeout=30,
        )
    except FileNotFoundError as error:
        raise SystemExit("docker not found — `make metrics` needs the compose stack") from error
    except subprocess.TimeoutExpired as error:
        raise SystemExit("rpk topic describe timed out after 30 s") from error
    except subprocess.CalledProcessError as error:
        detail = (error.stderr or error.stdout or "").strip()
        raise SystemExit(f"rpk topic describe {topic} failed: {detail}") from error
    return result.stdout


def lag_by_partition(end: dict[int, int], written: dict[int, int]) -> dict[int, int]:
    """``end - written`` clamped at zero; a partition never written owes its whole backlog."""
    return {
        partition: max(0, end - written.get(partition, 0))
        for partition, end in sorted(end.items())
    }


def ahead_partitions(end: dict[int, int], written: dict[int, int]) -> list[int]:
    """Partitions where Bronze is past the topic — offsets were reset under the Bronze."""
    return sorted(p for p, high in end.items() if written.get(p, 0) > high)


def bronze_only_partitions(end: dict[int, int], written: dict[int, int]) -> list[int]:
    """Partitions the Bronze knows and the topic does not (a smaller, recreated topic)."""
    return sorted(set(written) - set(end))


def discard_share(counters: dict[str, int]) -> tuple[dict[str, int], float]:
    parts = {key: int(counters[key]) for key in COUNTER_FIELDS[1:]}
    consumed = int(counters["consumed"])
    total = sum(parts.values())
    return parts, (100.0 * total / consumed if consumed else 0.0)


def build_report(args: argparse.Namespace) -> dict:
    counters = read_counters(Path(args.counters))
    ledger = silver_ledger(args.dsn, args.gap_seconds)
    watermarks = topic_watermarks(describe_topic(args.topic))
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
        "lag_negative_partitions": ahead_partitions(watermarks, written),
        "bronze_only_partitions": bronze_only_partitions(watermarks, written),
        "watermarks": {str(partition): value for partition, value in watermarks.items()},
        "bronze_next_offsets": {str(partition): value for partition, value in written.items()},
        "source": (
            "throughput start-to-start from silver.batch_runs; lag from rpk topic describe "
            "minus the Bronze position"
        ),
    }


def format_seconds(value: float | None) -> str:
    return "n/a" if value is None else f"{value:.2f} s"


def render_markdown(report: dict) -> str:
    per_second = report["events_per_second"]
    throughput = (
        f"{per_second:,.0f} ev/s ({report['session_consumed']:,} in "
        f"{report['session_seconds']:.1f} s, {report['session_batches']} batches)"
        if per_second is not None
        else "n/a (no session with two batches)"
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
    if report["lag_negative_partitions"]:
        partitions = ", ".join(str(p) for p in report["lag_negative_partitions"])
        lines += [
            "",
            (
                f"**Bronze is ahead of the topic on partition(s) {partitions}** — the offsets were "
                "reset under it (a new topic without `make bronze-reset`); the lag is not a backlog."
            ),
        ]
    if report["bronze_only_partitions"]:
        partitions = ", ".join(str(p) for p in report["bronze_only_partitions"])
        lines += [
            "",
            (
                f"**Bronze has partition(s) {partitions} that the topic does not** — the topic was "
                "recreated with fewer partitions; those rows are not counted in the lag."
            ),
        ]
    return "\n".join(lines)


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
        default=DEFAULT_GAP_SECONDS,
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
        # Write then rename: an interrupted run must not leave a truncated metrics.json behind.
        staging = path.with_name(path.name + ".tmp")
        staging.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        staging.replace(path)
        print()
        print(f"json: {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
