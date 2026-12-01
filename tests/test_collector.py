import asyncio
import json
import threading
from dataclasses import replace

import pytest
from websockets.asyncio.server import serve

from poly_orderbook import collector, journal
from poly_orderbook.collector import (
    ResyncError,
    StorageError,
    assess,
    check_disk,
    record,
    run_session,
)
from poly_orderbook.config import Config
from poly_orderbook.domain import Book, Frame, normalize
from poly_orderbook.markets import Market


async def test_real_socket_records_snapshots_updates_and_resolution(tmp_path, monkeypatch):
    config = Config(data_dir=tmp_path, min_free_bytes=1)
    journal.initialize(config.journal)
    journal.start_recording(config.journal, "r", 1, ())
    market = Market("1", "example", "Example?", ("yes", "no"), ("Yes", "No"), "test")

    async def server(socket):
        subscription = json.loads(await socket.recv())
        assert subscription["initial_dump"] is True
        snapshots = list(
            map(
                lambda asset: {
                    "event_type": "book",
                    "asset_id": asset,
                    "bids": [],
                    "asks": [],
                },
                market.asset_ids,
            )
        )
        await socket.send(json.dumps(snapshots))
        await socket.send(
            json.dumps({"event_type": "market_resolved", "assets_ids": ["yes", "no"]})
        )
        # Wait until the collector finishes its normal unsubscribe/close sequence.
        async for message in socket:
            if message == "PING":
                await socket.send("PONG")

    async with serve(server, "127.0.0.1", 0) as listener:
        port = listener.sockets[0].getsockname()[1]
        monkeypatch.setattr(collector, "STREAM", f"ws://127.0.0.1:{port}")
        stop = asyncio.Event()
        await asyncio.wait_for(run_session(config, "r", "c", (market,), stop), 5)
    assert stop.is_set()
    frames = journal.read_frames(config.journal, "r")
    assert len(frames) >= 3
    assert any("market_resolved" in frame.payload for frame in frames)
    assert "gap_start_ns" in frames[-1].payload


def test_bad_messages_and_inconsistent_best_prices_force_resync():
    frame = Frame(
        1,
        "r",
        "c",
        1,
        1,
        '{"event_type":"price_change","price_changes":[{'
        '"asset_id":"yes","side":"BUY","price":"0.4","size":"1","best_bid":"0.8"}]}',
    )
    with pytest.raises(ResyncError, match="differs"):
        assess({"yes": Book("yes", available=True)}, normalize(frame))


def test_low_disk_stops_before_ingestion(tmp_path):
    config = replace(Config(data_dir=tmp_path), min_free_bytes=2**63)
    with pytest.raises(StorageError, match="free disk"):
        check_disk(config)


async def test_failed_journal_write_stops_collection(tmp_path, monkeypatch):
    def fail(*args):
        raise OSError("simulated disk failure")

    monkeypatch.setattr(journal, "append_frame", fail)
    with pytest.raises(StorageError, match="journal"):
        await collector.persist(Config(data_dir=tmp_path), "r", "c", "PONG")


@pytest.mark.parametrize("automatic", (False, True))
async def test_resolution_finishes_before_requested_duration(tmp_path, monkeypatch, automatic):
    config = Config(
        data_dir=tmp_path, markets=("example",), min_free_bytes=1, auto_select=automatic
    )
    market = Market("1", "example", "Example?", ("yes", "no"), ("Yes", "No"), "test")

    async def resolve(client, values, selected_automatically):
        assert values == config.markets
        assert selected_automatically is automatic
        return (market,)

    async def server(socket):
        await socket.recv()
        await socket.send(
            json.dumps({"event_type": "market_resolved", "assets_ids": ["yes", "no"]})
        )
        async for message in socket:
            if message == "PING":
                await socket.send("PONG")

    monkeypatch.setattr(collector, "select_markets", resolve)
    async with serve(server, "127.0.0.1", 0) as listener:
        monkeypatch.setattr(
            collector, "STREAM", f"ws://127.0.0.1:{listener.sockets[0].getsockname()[1]}"
        )
        recording_id = await asyncio.wait_for(record(config, duration=60), timeout=5)
    assert journal.recordings(config.journal)[0]["id"] == recording_id
    assert journal.recordings(config.journal)[0]["ended_ns"] is not None


async def test_cancelled_receipt_finishes_before_shutdown_can_overtake_it(tmp_path, monkeypatch):
    config = Config(data_dir=tmp_path)
    journal.initialize(config.journal)
    original = journal.append_frame
    entered, released = threading.Event(), threading.Event()

    def delayed(*args):
        entered.set()
        assert released.wait(3)
        return original(*args)

    monkeypatch.setattr(journal, "append_frame", delayed)
    task = asyncio.create_task(collector.persist(config, "r", "c", "PONG"))
    assert await asyncio.to_thread(entered.wait, 3)
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done()
    released.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert len(journal.read_frames(config.journal, "r")) == 1
