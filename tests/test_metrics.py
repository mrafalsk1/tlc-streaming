"""The metric arithmetic: session split, lag from offsets, discard share and the rpk JSON."""

from __future__ import annotations

import json
from argparse import Namespace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from scripts import metrics
from scripts.metrics import (
    ahead_partitions,
    bronze_next_offsets,
    bronze_only_partitions,
    discard_share,
    lag_by_partition,
    measurable_session,
    read_counters,
    session_totals,
    split_sessions,
    topic_watermarks,
)

T0 = datetime(2026, 11, 30, 23, 0, tzinfo=UTC)


def describe(partitions: dict[int, int], declared: int | None = None) -> str:
    """What `rpk topic describe -p --format json` returns, trimmed to what the script reads."""
    return json.dumps(
        [
            {
                "summary": {
                    "name": "trips.raw",
                    "partitions": len(partitions) if declared is None else declared,
                },
                "partitions": [
                    {"partition": partition, "high_watermark": watermark}
                    for partition, watermark in partitions.items()
                ],
            }
        ]
    )


def test_split_sessions_breaks_at_a_pause() -> None:
    rows = [
        (100, T0),
        (200, T0 + timedelta(seconds=5)),
        (50, T0 + timedelta(hours=1)),
        (60, T0 + timedelta(seconds=3603)),
    ]

    sessions = split_sessions(rows, gap_seconds=60)

    assert [len(session) for session in sessions] == [2, 2]
    assert session_totals(sessions[-1]) == (110, 3.0, 2)


def test_split_sessions_keeps_a_continuous_run_whole() -> None:
    rows = [(10, T0), (20, T0 + timedelta(seconds=4)), (30, T0 + timedelta(seconds=9))]

    assert split_sessions(rows, gap_seconds=60) == [rows]
    assert session_totals(rows) == (60, 9.0, 3)


def test_a_single_batch_has_no_span() -> None:
    assert session_totals([(500, T0)]) == (500, 0.0, 1)
    assert session_totals([]) == (0, 0.0, 0)


def test_measurable_session_skips_a_trailing_straggler() -> None:
    rows = [
        (100, T0),
        (200, T0 + timedelta(seconds=5)),
        (13, T0 + timedelta(minutes=7)),  # one late event, minutes after the drain
    ]

    assert measurable_session(rows, gap_seconds=60) == (300, 5.0, 2)


def test_measurable_session_ignores_a_straggler_that_took_two_batches() -> None:
    rows = [
        (50_000, T0),
        (50_000, T0 + timedelta(seconds=5)),
        (13, T0 + timedelta(minutes=7)),
        (10, T0 + timedelta(seconds=425)),
    ]

    assert measurable_session(rows, gap_seconds=60) == (100_000, 5.0, 2)


def test_measurable_session_keeps_the_last_session_when_none_has_a_span() -> None:
    assert measurable_session([(13, T0)], gap_seconds=60) == (13, 0.0, 1)


def test_topic_watermarks_reads_partition_and_high_watermark() -> None:
    text = describe({0: 35682, 1: 53356})

    assert topic_watermarks(text) == {0: 35682, 1: 53356}


def test_topic_watermarks_fails_when_a_partition_row_is_missing() -> None:
    with pytest.raises(SystemExit, match="declared 2 partitions but listed 1"):
        topic_watermarks(describe({0: 100}, declared=2))


def test_topic_watermarks_fails_instead_of_reporting_zero_lag() -> None:
    with pytest.raises(SystemExit, match="not JSON"):
        topic_watermarks("TOPIC  STATUS\ntrips.raw  OK\n")
    with pytest.raises(SystemExit, match="no partition"):
        topic_watermarks(describe({}))


def test_lag_is_end_minus_written_and_never_negative() -> None:
    assert lag_by_partition({0: 100, 1: 50, 2: 7}, {0: 90, 1: 60}) == {0: 10, 1: 0, 2: 7}


def test_ahead_partitions_exposes_a_reset_topic() -> None:
    assert ahead_partitions({0: 100, 1: 50}, {0: 100, 1: 60}) == [1]


def test_bronze_only_partitions_exposes_a_smaller_topic() -> None:
    assert bronze_only_partitions({0: 100}, {0: 100, 9: 5000}) == [9]


def test_discard_share_splits_and_totals() -> None:
    counters = {
        "consumed": 1000,
        "valid_stored": 988,
        "invalid": 5,
        "late_dropped": 4,
        "duplicates_dropped": 2,
        "rejected": 1,
    }

    parts, pct = discard_share(counters)

    assert parts == {"invalid": 5, "late_dropped": 4, "duplicates_dropped": 2, "rejected": 1}
    assert pct == pytest.approx(1.2)


def test_bronze_next_offsets_is_max_plus_one_per_partition(tmp_path: Path) -> None:
    table = pa.Table.from_pylist(
        [
            {"kafka_partition": 0, "kafka_offset": 10},
            {"kafka_partition": 0, "kafka_offset": 11},
            {"kafka_partition": 1, "kafka_offset": 0},
        ]
    )
    pq.write_table(table, tmp_path / "part-0.parquet")

    assert bronze_next_offsets(tmp_path) == {0: 12, 1: 1}


def test_read_counters_names_the_missing_field(tmp_path: Path) -> None:
    path = tmp_path / "counters.json"
    path.write_text(json.dumps({"consumed": 10}), encoding="utf-8")

    with pytest.raises(SystemExit, match="late_dropped"):
        read_counters(path)


def test_read_counters_rejects_a_truncated_file(tmp_path: Path) -> None:
    path = tmp_path / "counters.json"
    path.write_text('{"consumed": 10,', encoding="utf-8")

    with pytest.raises(SystemExit, match="not valid JSON"):
        read_counters(path)


def test_report_rates_the_session_and_discards_the_all_time_counters(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    counters = {
        "consumed": 200_000,
        "valid_stored": 197_014,
        "invalid": 2_986,
        "late_dropped": 0,
        "duplicates_dropped": 0,
        "rejected": 0,
    }
    path = tmp_path / "counters.json"
    path.write_text(json.dumps(counters), encoding="utf-8")
    monkeypatch.setattr(
        metrics,
        "silver_ledger",
        lambda dsn, gap: {
            "consumed": 100,
            "seconds": 10.0,
            "batches": 2,
            "rows": 200_000,
            "p50": 24.0,
            "p95": None,
        },
    )
    monkeypatch.setattr(metrics, "describe_topic", lambda topic: describe({0: 100}))
    monkeypatch.setattr(metrics, "bronze_next_offsets", lambda path: {0: 90})
    args = Namespace(counters=path, dsn="x", topic="t", dir=tmp_path, gap_seconds=60.0)

    report = metrics.build_report(args)

    # 100 / 10 s, not 200,000 / 10 s: the rate is the session, the counters are cumulative.
    assert report["events_per_second"] == 10.0
    assert report["consumed"] == 200_000
    assert report["lag_total"] == 10
    assert report["lag_negative_partitions"] == []
    assert report["bronze_only_partitions"] == []
    assert report["discard_pct"] == pytest.approx(1.49)
    assert "n/a" in metrics.render_markdown(report)  # p95 None survives the table
