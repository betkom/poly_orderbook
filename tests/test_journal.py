import pytest

from poly_orderbook import journal
from poly_orderbook.domain import Book


def test_durable_order_and_transactional_progress(tmp_path):
    path = tmp_path / "journal.db"
    journal.initialize(path)
    journal.start_recording(path, "r", 1, ())
    first = journal.append_frame(path, "r", "a", 10, 1, "PONG")
    second = journal.append_frame(path, "r", "b", 5, 2, "PONG")
    assert journal.read_frames(path, "r") == (first, second)
    journal.commit_batch(
        path,
        "batch",
        "r",
        first.index,
        second.index,
        tmp_path / "manifest.json",
        {"yes": Book("yes")},
    )
    assert journal.load_progress(path, "r") == (second.index, {"yes": Book("yes")})
    journal.prune_uploaded(path, 100)
    assert len(journal.read_frames(path, "r")) == 2
    journal.mark_uploaded(path, "batch", 100)
    journal.prune_uploaded(path, 100)
    assert journal.read_frames(path, "r") == ()
    assert journal.load_progress(path, "r")[0] == second.index


def test_crash_recovery_marks_old_recording_unavailable(tmp_path):
    path = tmp_path / "journal.db"
    journal.initialize(path)
    journal.start_recording(path, "r", 1, ())
    journal.append_frame(path, "r", "c", 10, 10, "PONG")
    journal.recover_interrupted(path, 100, 100)
    frames = journal.read_frames(path, "r")
    assert '"gap_start_ns":10' in frames[-1].payload
    assert journal.recordings(path)[0]["ended_ns"] == 100
    journal.recover_interrupted(path, 200, 200)
    assert len(journal.read_frames(path, "r")) == len(frames)


def test_destination_is_bound_before_acknowledging_uploads(tmp_path):
    path = tmp_path / "journal.db"
    journal.initialize(path)
    journal.bind_destination(path, "synthetic-bucket", "prefix")
    journal.bind_destination(path, "synthetic-bucket", "prefix")
    with pytest.raises(ValueError, match="destination changed"):
        journal.bind_destination(path, "different-bucket", "prefix")
