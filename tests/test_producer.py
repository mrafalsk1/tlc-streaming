"""Replay tests: ordering, pacing (`Pacer`), injection flags and run accounting."""

from __future__ import annotations

import json
import time
from datetime import datetime
from pathlib import Path
from typing import Any, ClassVar

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import producer.producer as replay
from producer.schema import EVENT_FIELDS


def write_parquet(path: Path, pickups: list[datetime]) -> Path:
    """Minimal Parquet (TLC columns) with one row per pickup, in the given order."""
    rows = [
        {
            "tpep_pickup_datetime": pickup,
            "tpep_dropoff_datetime": pickup.replace(minute=pickup.minute + 10),
            "PULocationID": 114,
            "DOLocationID": 48,
            "fare_amount": 10.0,
            "tip_amount": 1.0,
            "total_amount": 12.0,
            "payment_type": 1,
            "trip_distance": 2.0,
        }
        for pickup in pickups
    ]
    pq.write_table(pa.Table.from_pylist(rows), path)
    return path


def test_iter_rows_orders_by_pickup(tmp_path: Path) -> None:
    path = write_parquet(
        tmp_path / "month.parquet",
        [
            datetime(2024, 1, 1, 0, 3),
            datetime(2024, 1, 1, 0, 1),
            datetime(2024, 1, 1, 0, 5),
            datetime(2024, 1, 1, 0, 2),
        ],
    )

    pickups = [row["tpep_pickup_datetime"] for row in replay.iter_rows(path)]

    assert pickups == sorted(pickups)
    assert len(pickups) == 4


def test_pace_sleeps_only_the_remaining_time(monkeypatch: pytest.MonkeyPatch) -> None:
    slept: list[float] = []
    clock = [100.5]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(time, "sleep", slept.append)

    pacer = replay.Pacer(rate=10.0)
    pacer.wait(10)  # anchor at 100.5 with 10 messages on the clock
    assert slept == []

    clock[0] = 100.9
    pacer.wait(15)  # deadline 101.0: 0.1 s left
    assert slept == [pytest.approx(0.1)]

    slept.clear()
    clock[0] = 102.0
    pacer.wait(16)  # deadline 101.1: already passed
    replay.Pacer(rate=0.0).wait(10_000)  # no throttle
    replay.Pacer(rate=1_000.0).wait(0)  # anchor only
    assert slept == []


def test_pacer_reanchor_does_not_owe_the_messages_already_sent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A new month starts at the pace of the rate, not paying again for everything already sent."""
    slept: list[float] = []
    clock = [0.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(time, "sleep", slept.append)

    pacer = replay.Pacer(rate=2.0)
    pacer.wait(1_481_701)  # end of the first month
    pacer.reanchor()  # the next month is read and sorted, then replayed
    clock[0] = 5.0  # the sort is not pacing credit
    pacer.wait(1_481_702)  # first send of the new month: anchor, no sleep
    pacer.wait(1_481_703)  # half a second at 2 ev/s
    assert slept == [pytest.approx(0.5)]
    assert max(slept) < 1.0  # the old anchor slept 1_481_702 / 2 = 740_851 s here


@pytest.mark.parametrize("flag", ["--rate", "--limit", "--dupes", "--dirty", "--late-seconds"])
def test_parse_args_rejects_negative(flag: str) -> None:
    with pytest.raises(SystemExit):
        replay.parse_args([flag, "-1"])


def test_parse_args_caps_dirty_ahead_of_the_late_window() -> None:
    with pytest.raises(SystemExit):
        replay.parse_args(["--dirty", str(replay.MAX_DIRTY_AHEAD_S + 1)])


def test_parse_args_caps_the_late_shift() -> None:
    assert replay.parse_args(["--late-seconds", "0"]).late_seconds == 0
    with pytest.raises(SystemExit):
        replay.parse_args(["--late-seconds", str(replay.MAX_LATE_BACK_S + 1)])


class FakeProducer:
    """Replaces confluent-kafka: records the messages and confirms everything right away."""

    instances: ClassVar[list[FakeProducer]] = []

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self.messages: list[tuple[str, bytes, bytes]] = []
        FakeProducer.instances.append(self)

    def produce(self, topic: str, key: bytes, value: bytes, on_delivery: Any) -> None:
        self.messages.append((topic, key, value))
        on_delivery(None, None)

    def poll(self, timeout: float) -> int:
        return 0

    def flush(self, timeout: float) -> int:
        return 0


class FakeMsg:
    """The error callback only uses topic/partition/offset for the sample."""

    def __init__(self, topic: str) -> None:
        self._topic = topic

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return 0

    def offset(self) -> int:
        return 0


class FailingProducer(FakeProducer):
    """Broker that refuses everything: exercises the failure counter and the exit 1."""

    def produce(self, topic: str, key: bytes, value: bytes, on_delivery: Any) -> None:
        self.messages.append((topic, key, value))
        on_delivery(RuntimeError("broker is down"), FakeMsg(topic))


def run_replay(monkeypatch: pytest.MonkeyPatch, path: Path, *extra: str) -> int:
    FakeProducer.instances.clear()
    monkeypatch.setattr(replay, "Producer", FakeProducer)
    args = replay.parse_args(
        [
            "--files",
            str(path),
            "--rate",
            "0",
            "--limit",
            "3",
            "--log-every",
            "600",
            *extra,
        ]
    )
    return replay.run(args)


def test_run_injects_dupes_and_dirty(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    path = write_parquet(
        tmp_path / "month.parquet",
        [
            datetime(2024, 1, 1, 0, 3),
            datetime(2024, 1, 1, 0, 1),
            datetime(2024, 1, 1, 0, 2),
        ],
    )

    assert run_replay(monkeypatch, path, "--dupes", "2", "--dirty", "4") == 0

    messages = FakeProducer.instances[-1].messages
    events = [json.loads(value) for _, _, value in messages]
    # send order: real, duplicate, dirty(0), real, duplicate, dirty(1), real, dirty(2), dirty(3)
    assert len(events) == 3 + 2 + 4
    assert events[1] == events[0]
    assert events[4] == events[3]
    assert [event["event_time"] for event in events[::3]] == [
        "2024-01-01T00:01:00",
        "2024-01-01T00:02:00",
        "2024-01-01T00:03:00",
    ]
    for event in events:
        assert tuple(event) == EVENT_FIELDS

    dirty = [events[2], events[5], events[7], events[8]]
    assert len({event["trip_id"] for event in dirty}) == 4
    assert dirty[0]["pickup_zone_id"] is None
    assert dirty[1]["dropoff_at"] == dirty[1]["event_time"]
    assert dirty[2]["fare_amount"] < 0
    assert dirty[3]["total_amount"] > 10_000


def test_run_injects_a_late_event_after_the_replay(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    path = write_parquet(
        tmp_path / "month.parquet",
        [
            datetime(2024, 1, 1, 0, 1),
            datetime(2024, 1, 1, 0, 2),
            datetime(2024, 1, 1, 0, 3),
        ],
    )

    assert run_replay(monkeypatch, path, "--late-seconds", "1200") == 0

    events = [json.loads(value) for _, _, value in FakeProducer.instances[-1].messages]
    assert len(events) == 4
    assert [event["event_time"] for event in events[:3]] == [
        "2024-01-01T00:01:00",
        "2024-01-01T00:02:00",
        "2024-01-01T00:03:00",
    ]
    late = events[-1]
    # 20 min behind the last real event, and a new id: a straggler, not a duplicate
    assert late["event_time"] == "2023-12-31T23:43:00"
    assert late["trip_id"] not in {event["trip_id"] for event in events[:3]}
    assert tuple(late) == EVENT_FIELDS
    # the injected event is stamped at send time, not with the base's emit_time
    assert late["emit_time"] >= events[0]["emit_time"]


def test_run_sends_the_late_event_after_dupes_and_dirty(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    path = write_parquet(
        tmp_path / "month.parquet",
        [
            datetime(2024, 1, 1, 0, 1),
            datetime(2024, 1, 1, 0, 2),
            datetime(2024, 1, 1, 0, 3),
        ],
    )

    assert run_replay(monkeypatch, path, "--dupes", "2", "--dirty", "2", "--late-seconds", "60") == 0

    events = [json.loads(value) for _, _, value in FakeProducer.instances[-1].messages]
    # send order: e1, dup(e1), dirty(0), e2, dup(e2), dirty(1), e3, late
    assert len(events) == 8
    assert events[-1]["event_time"] == "2024-01-01T00:02:00"  # 60 s behind e3
    assert events[-1]["emit_time"] >= events[-2]["emit_time"]


def test_run_keeps_the_replay_only_when_the_late_shift_is_zero(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    path = write_parquet(
        tmp_path / "month.parquet",
        [
            datetime(2024, 1, 1, 0, 1),
            datetime(2024, 1, 1, 0, 2),
            datetime(2024, 1, 1, 0, 3),
        ],
    )

    assert run_replay(monkeypatch, path, "--late-seconds", "0") == 0

    assert len(FakeProducer.instances[-1].messages) == 3


def test_run_fails_when_limit_is_not_reached(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    path = write_parquet(tmp_path / "month.parquet", [datetime(2024, 1, 1, 0, 1)])

    FakeProducer.instances.clear()
    monkeypatch.setattr(replay, "Producer", FakeProducer)
    args = replay.parse_args(["--files", str(path), "--rate", "0", "--limit", "10"])
    assert replay.run(args) == 1


def test_run_fails_when_delivery_fails(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    path = write_parquet(
        tmp_path / "month.parquet",
        [datetime(2024, 1, 1, 0, 1), datetime(2024, 1, 1, 0, 2)],
    )

    FakeProducer.instances.clear()
    monkeypatch.setattr(replay, "Producer", FailingProducer)
    args = replay.parse_args(["--files", str(path), "--rate", "0", "--limit", "2"])

    assert replay.run(args) == 1
    assert len(FakeProducer.instances[-1].messages) == 2
