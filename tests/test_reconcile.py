"""Reconciliation terms: the accounting identity and the Bronze dedup by Kafka position."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from scripts.reconcile import bronze_counts, check_terms

COUNTERS = {
    "consumed": 101,
    "valid_stored": 90,
    "invalid": 9,
    "late_dropped": 1,
    "duplicates_dropped": 1,
    "rejected": 0,
}

SILVER = {
    "rows": 99,
    "distinct": 99,
    "valid": 90,
    "invalid": 9,
    "windows": 10,
    "window_trips": 90,
    "batches": 3,
}


def test_terms_close_when_every_parcel_matches() -> None:
    checks = check_terms(101, SILVER, COUNTERS)

    assert all(got == expected for _, got, expected in checks)


def test_terms_expose_the_parcel_that_does_not_add_up() -> None:
    broken = dict(COUNTERS, late_dropped=0)

    failed = [label for label, got, expected in check_terms(101, SILVER, broken) if got != expected]

    assert failed == ["consumed = stored + late + duplicates + rejected"]


def test_bronze_counts_deduplicates_replayed_offsets(tmp_path: Path) -> None:
    table = pa.Table.from_pylist(
        [
            {"kafka_partition": 0, "kafka_offset": 10},
            {"kafka_partition": 0, "kafka_offset": 10},  # at-least-once replay
            {"kafka_partition": 1, "kafka_offset": 0},
        ]
    )
    pq.write_table(table, tmp_path / "part-0.parquet")

    rows, pairs, repeated, files = bronze_counts(tmp_path)

    assert (rows, pairs, repeated, files) == (3, 2, 1, 1)
