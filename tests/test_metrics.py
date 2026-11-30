"""The metric arithmetic: session split, lag from offsets, discard share and the rpk parse."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from scripts.metrics import (
    bronze_next_offsets,
    discard_share,
    lag_by_partition,
    latest_session,
    topic_high_watermarks,
)

T0 = datetime(2026, 11, 30, 23, 0, tzinfo=UTC)


def test_latest_session_stops_at_a_pause() -> None:
    rows = [
        (100, T0),
        (200, T0 + timedelta(seconds=5)),
        (50, T0 + timedelta(hours=1)),
        (60, T0 + timedelta(seconds=3603)),
    ]

    consumed, span, batches = latest_session(rows, gap_seconds=60)

    assert (consumed, span, batches) == (110, 3.0, 2)


def test_latest_session_keeps_a_continuous_run_whole() -> None:
    rows = [(10, T0), (20, T0 + timedelta(seconds=4)), (30, T0 + timedelta(seconds=9))]

    consumed, span, batches = latest_session(rows, gap_seconds=60)

    assert (consumed, span, batches) == (60, 9.0, 3)


def test_latest_session_of_a_single_batch_has_no_span() -> None:
    assert latest_session([(500, T0)]) == (500, 0.0, 1)
    assert latest_session([]) == (0, 0.0, 0)


def test_topic_high_watermarks_reads_the_last_column() -> None:
    text = (
        "PARTITION  LEADER  EPOCH  REPLICAS  LOG-START-OFFSET  HIGH-WATERMARK\n"
        "0          0       75     [0]       0                 35682\n"
        "1          0       75     [0]       0                 53356\n"
    )

    assert topic_high_watermarks(text) == {0: 35682, 1: 53356}


def test_topic_high_watermarks_ignores_headers_and_noise() -> None:
    assert topic_high_watermarks("PARTITION  LEADER\n\n") == {}


def test_lag_is_end_minus_written_and_never_negative() -> None:
    assert lag_by_partition({0: 100, 1: 50, 2: 7}, {0: 90, 1: 60}) == {0: 10, 1: 0, 2: 7}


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
