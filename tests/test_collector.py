import asyncio
import json
import threading
from dataclasses import replace
from decimal import Decimal

import pytest
from websockets.asyncio.server import serve

from poly_orderbook import collector, journal
from poly_orderbook.collector import (
    ResyncError,
    StorageError,
    assess,
    check_disk,
    record,
)
from poly_orderbook.config import Config
from poly_orderbook.domain import Book, Frame, normalize
from poly_orderbook.markets import Market
from poly_orderbook.replay import replay_at


def test_inconsistent_best_prices_force_resync():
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
async def test_recorder_persists_heartbeat_books_updates_and_resolution(
    tmp_path, monkeypatch, automatic
):
    config = Config(
        data_dir=tmp_path, markets=("example",), min_free_bytes=1, auto_select=automatic
    )
    market = Market("1", "example", "Example?", ("yes", "no"), ("Yes", "No"), "test")

    async def resolve(client, values, selected_automatically):
        assert values == config.markets
        assert selected_automatically is automatic
        return (market,)

    unsubscribed = []

    async def server(socket):
        subscription = json.loads(await socket.recv())
        assert subscription["assets_ids"] == ["yes", "no"]
        assert subscription["initial_dump"] is True
        assert await socket.recv() == "PING"
        await socket.send("PONG")
        await socket.send(
            json.dumps(
                list(
                    map(
                        lambda asset: {
                            "event_type": "book",
                            "asset_id": asset,
                            "bids": [{"price": "0.4", "size": "10"}],
                            "asks": [],
                        },
                        market.asset_ids,
                    )
                )
            )
        )
        await socket.send(
            json.dumps(
                {
                    "event_type": "price_change",
                    "price_changes": [
                        {"asset_id": "yes", "side": "BUY", "price": "0.4", "size": "3"},
                    ],
                }
            )
        )
        await socket.send(
            json.dumps({"event_type": "market_resolved", "assets_ids": ["yes", "no"]})
        )
        async for message in socket:
            if message == "PING":
                await socket.send("PONG")
            else:
                unsubscribed.append(json.loads(message))

    monkeypatch.setattr(collector, "select_markets", resolve)
    async with serve(server, "127.0.0.1", 0) as listener:
        monkeypatch.setattr(
            collector, "STREAM", f"ws://127.0.0.1:{listener.sockets[0].getsockname()[1]}"
        )
        recording_id = await asyncio.wait_for(record(config, duration=60), timeout=5)
    assert journal.recordings(config.journal)[0]["id"] == recording_id
    assert journal.recordings(config.journal)[0]["ended_ns"] is not None
    frames = journal.read_frames(config.journal, recording_id)
    assert any(frame.payload == "PONG" for frame in frames)
    assert any("gap_start_ns" in frame.payload for frame in frames)
    assert {
        asset
        for message in unsubscribed
        if message["operation"] == "unsubscribe"
        for asset in message["assets_ids"]
    } == {"yes", "no"}
    update = next(frame for frame in frames if '"price_change"' in frame.payload)
    book = replay_at(config, "yes", update.received_ns, recording_id)
    assert book.available and book.bids == ((Decimal("0.4"), Decimal("3")),)
    resolved = next(frame for frame in frames if '"market_resolved"' in frame.payload)
    assert replay_at(config, "yes", resolved.received_ns, recording_id).resolved
    assert replay_at(config, "no", resolved.received_ns, recording_id).resolved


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
