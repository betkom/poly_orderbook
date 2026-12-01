from dataclasses import replace
from decimal import Decimal

import pyarrow.parquet as pq
import pytest
from test_archive import setup_recording

from poly_orderbook import journal
from poly_orderbook.archive import seal_pending
from poly_orderbook.config import Config
from poly_orderbook.demo import create_demo
from poly_orderbook.domain import dumps
from poly_orderbook.replay import (
    coverage,
    export_range,
    playback_delays,
    read_events,
    replay_at,
    select_recording,
    timeline,
)


def test_bounded_batches_preserve_atomic_frames_and_replay_matches_source(tmp_path):
    config = replace(setup_recording(tmp_path), batch_bytes=1)
    atomic = journal.append_frame(
        config.journal,
        "synthetic",
        "connection",
        5_000_000_000,
        5_000_000_000,
        dumps(
            [
                {
                    "event_type": "book",
                    "asset_id": "yes",
                    "bids": [{"price": "0.2", "size": "10"}],
                    "asks": [],
                },
                {
                    "event_type": "price_change",
                    "price_changes": [
                        {"asset_id": "yes", "side": "BUY", "price": "0.2", "size": "7"}
                    ],
                },
                {
                    "event_type": "price_change",
                    "price_changes": [
                        {"asset_id": "yes", "side": "BUY", "price": "0.2", "size": "9"}
                    ],
                },
            ]
        ),
    )
    seal_pending(config, force=True, now_ns=6_000_000_000)
    manifests = select_recording(config, "yes", "synthetic")
    assert tuple((item["start_frame"], item["end_frame"]) for item in manifests) == (
        (1, 1),
        (2, 2),
        (3, 3),
        (4, 4),
        (5, 5),
    )
    raw = (
        pq.ParquetFile(config.data_dir / "archive" / manifests[-1]["files"]["raw"]["path"])
        .read()
        .to_pylist()
    )
    assert len(raw) == 1 and raw[0]["payload"] == atomic.payload
    events = read_events(config, manifests, "yes")
    assert tuple(event.event_index for event in events if event.frame_index == atomic.index) == (
        0,
        1,
        2,
    )

    def observed(second):
        book = replay_at(config, "yes", second * 1_000_000_000, "synthetic")
        return book.available, book.bids, book.asks

    def depth(price, size):
        return ((Decimal(price), Decimal(size)),)

    # Independent expected states catch bugs shared by checkpoint and full replay.
    assert tuple(map(observed, range(1, 6))) == (
        (True, depth("0.4", "10"), depth("0.6", "5")),
        (True, depth("0.4", "3"), depth("0.6", "5")),
        (False, depth("0.4", "3"), depth("0.6", "5")),
        (True, (), ()),
        (True, depth("0.2", "9"), ()),
    )
    assert not replay_at(config, "yes", 10_000_000_000, "synthetic").available


def test_demo_coverage_speed_and_exports(tmp_path):
    config = Config(data_dir=tmp_path)
    recording_id = create_demo(config)
    manifests = select_recording(config, "demo-yes", recording_id)
    events = read_events(config, manifests, "demo-yes")
    points = timeline(events, "demo-yes")
    intervals = coverage(events, "demo-yes", points[0].received_ns, points[-1].received_ns)
    assert any(not item.available and item.reason == "synthetic disconnect" for item in intervals)
    assert points[-1].book.resolved
    tuple(map(lambda speed: assert_duration(points, speed), (1, 5, 20)))
    start = points[0].received_ns
    export_range(
        config, "demo-yes", start, start + 100_000_000_000, tmp_path / "export", recording_id
    )
    rows = pq.ParquetFile(tmp_path / "export/coverage.parquet").read().to_pylist()
    assert any(not row["available"] for row in rows)
    assert (tmp_path / "export/initial_book.json").exists()
    with pytest.raises(ValueError, match="end"):
        export_range(config, "demo-yes", start + 1, start, tmp_path / "bad", recording_id)


def assert_duration(points, speed):
    # The 20-second disconnect remains part of the 180-second recording at every speed.
    assert sum(playback_delays(points, speed)) == pytest.approx(180 / speed)


def test_retroactive_disconnect_invalidates_last_observation(tmp_path):
    config = setup_recording(tmp_path)
    journal.append_frame(
        config.journal,
        "synthetic",
        "c",
        8_000_000_000,
        8_000_000_000,
        '{"__control__":"gap","reason":"lost","gap_start_ns":4000000000}',
    )
    seal_pending(config, force=True, now_ns=9_000_000_000)
    assert not replay_at(config, "yes", 5_000_000_000, "synthetic").available
