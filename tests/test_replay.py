from dataclasses import replace
from functools import reduce

import pyarrow.parquet as pq
import pytest
from test_archive import setup_recording

from poly_orderbook import journal
from poly_orderbook.archive import seal_pending
from poly_orderbook.config import Config
from poly_orderbook.demo import create_demo
from poly_orderbook.domain import Book, apply_event, book_data
from poly_orderbook.replay import (
    coverage,
    export_range,
    playback_delays,
    read_events,
    replay_at,
    select_recording,
    timeline,
)


def test_seek_matches_full_reduction_at_every_frame_and_batch(tmp_path):
    config = replace(setup_recording(tmp_path), batch_bytes=1)
    seal_pending(config, force=True, now_ns=5_000_000_000)
    manifests = select_recording(config, "yes", "synthetic")
    events = read_events(config, manifests, "yes")
    tuple(
        map(
            lambda event: assert_same(
                replay_at(config, "yes", event.received_ns, "synthetic"),
                reduce(
                    apply_event,
                    filter(lambda row: row.frame_index <= event.frame_index, events),
                    {"yes": Book("yes")},
                )["yes"],
            ),
            events,
        )
    )
    assert not replay_at(config, "yes", 10_000_000_000, "synthetic").available


def assert_same(actual, expected):
    assert book_data(actual) == book_data(expected)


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
    assert sum(playback_delays(points, 5)) == pytest.approx(sum(playback_delays(points, 1)) / 5)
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
