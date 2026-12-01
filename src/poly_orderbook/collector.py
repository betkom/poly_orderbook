"""The imperative shell: bounded asynchronous I/O around an immutable book reducer."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
import shutil
import sqlite3
import time
from dataclasses import dataclass, replace
from decimal import Decimal
from uuid import uuid4

import httpx
from botocore.exceptions import BotoCoreError, ClientError
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import WebSocketException

from poly_orderbook import journal
from poly_orderbook.archive import exclusive_lock, seal_pending
from poly_orderbook.config import Config
from poly_orderbook.domain import Book, Event, apply_events, dumps, safe_normalize, select_events
from poly_orderbook.markets import Market, discover, select_markets
from poly_orderbook.s3 import prune_local, storage_report, upload_pending

STREAM = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
log = logging.getLogger("poly_orderbook")


class ResyncError(Exception):
    """Reconnect and wait for a new snapshot before serving book state."""


class StorageError(RuntimeError):
    """Stop collection instead of pretending messages were durably recorded."""


@dataclass(frozen=True)
class Session:
    books: dict[str, Book]
    last_received_ns: int
    last_pong: float
    last_ping: float
    last_tick_ns: int
    started: float


def check_disk(config: Config) -> None:
    if shutil.disk_usage(config.data_dir).free < config.min_free_bytes:
        raise StorageError("free disk below configured threshold; recording stopped")


async def persist(
    config: Config,
    recording_id: str,
    connection_id: str,
    payload: str,
    *,
    received_ns: int | None = None,
) -> tuple[Event, ...]:
    try:
        writing = asyncio.create_task(
            asyncio.to_thread(
                journal.append_frame,
                config.journal,
                recording_id,
                connection_id,
                received_ns if received_ns is not None else time.time_ns(),
                time.monotonic_ns(),
                payload,
            )
        )
        try:
            frame = await asyncio.shield(writing)
        except asyncio.CancelledError:
            # Finish this receipt before a shutdown gap can overtake it in the journal.
            await writing
            raise
    except (OSError, sqlite3.Error) as exc:
        raise StorageError("journal write failed; recording stopped") from exc
    return safe_normalize(frame)


async def gap(
    config: Config, recording_id: str, connection_id: str, reason: str, start_ns: int
) -> None:
    await persist(
        config,
        recording_id,
        connection_id,
        dumps(
            {
                "__control__": "gap",
                "reason": reason,
                "gap_start_ns": start_ns,
            }
        ),
    )
    log.warning(dumps({"event": "coverage_gap", "reason": reason}))


def assess(books: dict[str, Book], events: tuple[Event, ...]) -> dict[str, Book]:
    if any(event.kind == "gap" for event in events):
        raise ResyncError("malformed book message")
    updated = apply_events(books, events)

    def inconsistent(event: Event) -> bool:
        if event.kind != "change":
            return False
        payload = json.loads(event.payload)
        book = updated.get(event.asset_id, Book(event.asset_id))
        if not book.available:
            return False
        best_bid = str(book.bids[0][0]) if book.bids else None
        best_ask = str(book.asks[0][0]) if book.asks else None
        # Compare only the final change per asset; earlier rows can have intermediate BBOs.
        same_asset = tuple(filter(lambda item: item.asset_id == event.asset_id, events))
        if same_asset[-1] != event:
            return False
        return (
            best_bid is not None
            and "best_bid" in payload
            and Decimal(payload["best_bid"]) != Decimal(best_bid)
        ) or (
            best_ask is not None
            and "best_ask" in payload
            and Decimal(payload["best_ask"]) != Decimal(best_ask)
        )

    if any(map(inconsistent, events)):
        raise ResyncError("book differs from reported best prices")
    return updated


async def run_session(
    config: Config,
    recording_id: str,
    connection_id: str,
    markets: tuple[Market, ...],
    stop: asyncio.Event,
    closed_markets: asyncio.Queue[tuple[str, ...]] | None = None,
) -> None:
    assets = tuple(asset for market in markets for asset in market.asset_ids)
    seed = dict(map(lambda asset: (asset, Book(asset)), assets))
    now = time.monotonic()
    state = Session(seed, time.time_ns(), now, now - 10, time.time_ns(), now)
    async with connect(
        STREAM,
        ping_interval=None,
        open_timeout=20,
        close_timeout=5,
        max_size=8 * 1024**2,
        max_queue=32,
    ) as socket:
        await socket.send(
            dumps(
                {
                    "assets_ids": assets,
                    "type": "market",
                    "initial_dump": True,
                    "custom_feature_enabled": True,
                }
            )
        )
        log.info(dumps({"event": "connected", "assets": len(assets)}))
        try:
            # A live socket is an effectful stream, so this loop deliberately stays at the edge.
            while not stop.is_set():
                check_disk(config)
                if closed_markets is not None and not closed_markets.empty():
                    closed = closed_markets.get_nowait()
                    closed_events = await persist(
                        config,
                        recording_id,
                        connection_id,
                        dumps(
                            {
                                "event_type": "market_resolved",
                                "assets_ids": closed,
                            }
                        ),
                    )
                    state = replace(state, books=apply_events(state.books, closed_events))
                    await unsubscribe(socket, closed)
                if time.time_ns() - state.last_tick_ns > 30_000_000_000:
                    raise ResyncError("laptop sleep or event loop interruption")
                if time.monotonic() - state.last_pong > 30:
                    raise ResyncError("heartbeat timeout")
                if time.monotonic() - state.last_ping >= 10:
                    await socket.send("PING")
                    state = replace(state, last_ping=time.monotonic())
                pending = tuple(
                    filter(
                        lambda book: not book.available and not book.resolved, state.books.values()
                    )
                )
                if pending and time.monotonic() - state.started > 30:
                    raise ResyncError("initial snapshot timeout")
                if all(map(lambda book: book.resolved, state.books.values())):
                    stop.set()
                    return
                state = replace(state, last_tick_ns=time.time_ns())
                try:
                    payload = await asyncio.wait_for(socket.recv(), timeout=1)
                except TimeoutError:
                    continue
                received = time.time_ns()
                text = payload.decode("utf-8") if isinstance(payload, bytes) else payload
                events = await persist(
                    config, recording_id, connection_id, text, received_ns=received
                )
                events = select_events(events, state.books.keys())
                if received - state.last_tick_ns > 30_000_000_000:
                    raise ResyncError("laptop sleep during receive")
                updated = assess(state.books, events)
                resolved = tuple(
                    map(
                        lambda event: event.asset_id,
                        filter(lambda event: event.kind == "resolved", events),
                    )
                )
                if resolved:
                    await unsubscribe(socket, resolved)
                state = replace(
                    state,
                    books=updated,
                    last_received_ns=received,
                    last_pong=time.monotonic() if text == "PONG" else state.last_pong,
                )
        finally:
            await gap(
                config, recording_id, connection_id, "connection ended", state.last_received_ns
            )


async def unsubscribe(socket: ClientConnection, assets: tuple[str, ...]) -> None:
    await socket.send(dumps({"operation": "unsubscribe", "assets_ids": assets}))


async def wait_or_stop(stop: asyncio.Event, seconds: float) -> None:
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(stop.wait(), timeout=seconds)


async def collect(
    config: Config,
    recording_id: str,
    markets: tuple[Market, ...],
    stop: asyncio.Event,
    closed_markets: asyncio.Queue[tuple[str, ...]],
) -> None:
    attempt = 0
    while not stop.is_set():
        connection_id = uuid4().hex
        await gap(
            config, recording_id, connection_id, "waiting for fresh snapshots", time.time_ns()
        )
        started = time.monotonic()
        try:
            await run_session(config, recording_id, connection_id, markets, stop, closed_markets)
        except (OSError, TimeoutError, WebSocketException, ResyncError) as exc:
            reason = str(exc) if isinstance(exc, ResyncError) else type(exc).__name__
            log.warning(dumps({"event": "reconnect", "reason": reason}))
            attempt = 0 if time.monotonic() - started > 60 else min(attempt + 1, 6)
            await wait_or_stop(stop, random.uniform(0.5, 1) * min(60, 2**attempt))


async def refresh_metadata(
    config: Config, recording_id: str, markets: tuple[Market, ...]
) -> tuple[str, ...]:
    async with httpx.AsyncClient(timeout=20) as client:
        groups = await asyncio.gather(*map(lambda market: discover(client, market.slug), markets))
    current = tuple(
        replace(group[0], category=original.category)
        for original, group in zip(markets, groups, strict=True)
        if len(group) == 1
    )
    if len(current) != len(markets):
        raise ValueError("metadata refresh did not resolve watchlist uniquely")
    await asyncio.to_thread(
        journal.save_metadata,
        config.journal,
        recording_id,
        time.time_ns(),
        tuple(map(lambda market: market.data(), current)),
    )
    closed = tuple(asset for market in current if market.closed for asset in market.asset_ids)
    return closed


async def maintain(
    config: Config,
    recording_id: str,
    markets: tuple[Market, ...],
    stop: asyncio.Event,
    closed_markets: asyncio.Queue[tuple[str, ...]],
) -> None:
    last_metadata = time.monotonic()
    last_prune = 0.0
    while not stop.is_set():
        check_disk(config)
        await asyncio.to_thread(seal_pending, config, force=False, now_ns=time.time_ns())
        try:
            await asyncio.to_thread(upload_pending, config)
        except (BotoCoreError, ClientError, OSError, ValueError) as exc:
            log.warning(dumps({"event": "upload_pending", "reason": type(exc).__name__}))
        if time.monotonic() - last_metadata >= 300:
            try:
                closed = await refresh_metadata(config, recording_id, markets)
                if closed:
                    closed_markets.put_nowait(closed)
            except (httpx.HTTPError, ValueError, KeyError) as exc:
                log.warning(
                    dumps({"event": "metadata_refresh_failed", "reason": type(exc).__name__})
                )
            last_metadata = time.monotonic()
        if time.monotonic() - last_prune >= 3600:
            await asyncio.to_thread(prune_local, config, time.time_ns())
            last_prune = time.monotonic()
        log.info(dumps({"event": "status", **await asyncio.to_thread(storage_report, config)}))
        await wait_or_stop(stop, 5)


async def record(config: Config, duration: float | None = None) -> str:
    config.data_dir.mkdir(parents=True, exist_ok=True)
    with exclusive_lock(config.data_dir / "record.lock"):
        check_disk(config)
        journal.initialize(config.journal)
        journal.recover_interrupted(config.journal, time.time_ns(), time.monotonic_ns())
        async with httpx.AsyncClient(timeout=20) as client:
            markets = await select_markets(client, config.markets, config.auto_select)
        recording_id = uuid4().hex
        journal.start_recording(
            config.journal,
            recording_id,
            time.time_ns(),
            tuple(map(lambda market: market.data(), markets)),
        )
        stop = asyncio.Event()
        closed_markets: asyncio.Queue[tuple[str, ...]] = asyncio.Queue()

        async def deadline() -> None:
            if duration is not None:
                await wait_or_stop(stop, duration)
                stop.set()
            else:
                await stop.wait()

        try:
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(maintain(config, recording_id, markets, stop, closed_markets))
                tasks.create_task(deadline())
                await collect(config, recording_id, markets, stop, closed_markets)
                stop.set()
        finally:
            stop.set()
            try:
                await gap(config, recording_id, "shutdown", "recording stopped", time.time_ns())
                journal.finish_recording(config.journal, recording_id, time.time_ns())
                seal_pending(config, force=True, now_ns=time.time_ns())
            except (OSError, RuntimeError) as exc:
                log.error(dumps({"event": "shutdown_incomplete", "reason": type(exc).__name__}))
            try:
                await asyncio.to_thread(upload_pending, config)
            except (BotoCoreError, ClientError, OSError, ValueError) as exc:
                log.warning(dumps({"event": "upload_pending", "reason": type(exc).__name__}))
        return recording_id
