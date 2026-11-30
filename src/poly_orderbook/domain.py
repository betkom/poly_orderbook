"""Pure data transformations. No sockets, files, clocks, or AWS clients live here."""

from __future__ import annotations

import json
from collections.abc import Collection, Mapping
from dataclasses import asdict, dataclass, replace
from decimal import Decimal, InvalidOperation
from functools import reduce
from typing import Any


class DecodeError(ValueError):
    """A known book event cannot safely be applied."""


@dataclass(frozen=True)
class Frame:
    index: int
    recording_id: str
    connection_id: str
    received_ns: int
    monotonic_ns: int
    payload: str


@dataclass(frozen=True)
class Event:
    frame_index: int
    event_index: int
    recording_id: str
    connection_id: str
    received_ns: int
    monotonic_ns: int
    source_ts_ms: int | None
    asset_id: str
    kind: str
    payload: str

    @property
    def cursor(self) -> tuple[int, int]:
        return self.frame_index, self.event_index


Level = tuple[Decimal, Decimal]


@dataclass(frozen=True)
class Book:
    asset_id: str
    bids: tuple[Level, ...] = ()
    asks: tuple[Level, ...] = ()
    available: bool = False
    reason: str = "waiting for snapshot"
    resolved: bool = False
    tick_size: str | None = None
    last_trade: str | None = None


def dumps(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def decimal(value: Any, *, price: bool = False) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise DecodeError("invalid decimal") from exc
    if not result.is_finite() or result < 0 or (price and result > 1):
        raise DecodeError("price/quantity outside allowed range")
    # Never round market data silently to fit an analytics column.
    exponent = result.as_tuple().exponent
    if (
        len(result.as_tuple().digits) > 38
        or not isinstance(exponent, int)
        or exponent < -18
        or result.adjusted() >= 20
    ):
        raise DecodeError("decimal exceeds supported precision")
    return result


def required_text(message: dict[str, Any], key: str) -> str:
    value = message.get(key)
    if not isinstance(value, str) or not value:
        raise DecodeError(f"missing or invalid {key}")
    return value


def levels(value: Any, *, bids: bool) -> tuple[Level, ...]:
    if not isinstance(value, list):
        raise DecodeError("book levels must be arrays")
    parsed = tuple(map(lambda row: parse_level(row), value))
    if len(dict(parsed)) != len(parsed):
        raise DecodeError("duplicate price in snapshot")
    return tuple(sorted(filter(lambda level: level[1] > 0, parsed), reverse=bids))


def parse_level(row: Any) -> Level:
    if not isinstance(row, dict):
        raise DecodeError("invalid level")
    return decimal(row.get("price"), price=True), decimal(row.get("size"))


def source_timestamp(message: dict[str, Any]) -> int | None:
    value = message.get("timestamp")
    if value is None:
        return None
    try:
        result = int(value)
    except (ValueError, TypeError, OverflowError) as exc:
        raise DecodeError("invalid source timestamp") from exc
    if result < 0 or result > 2**63 - 1:
        raise DecodeError("invalid source timestamp")
    return result


def message_events(message: Any) -> tuple[tuple[str, str, dict[str, Any], int | None], ...]:
    if not isinstance(message, dict):
        raise DecodeError("message must be an object")
    kind = message.get("event_type", "unknown")
    timestamp = source_timestamp(message)
    if message.get("__control__") == "gap":
        return (("gap", str(message.get("asset_id", "*")), message, None),)
    if kind == "book":
        asset = required_text(message, "asset_id")
        levels(message.get("bids"), bids=True)
        levels(message.get("asks"), bids=False)
        return (("snapshot", asset, message, timestamp),)
    if kind == "price_change":
        changes = message.get("price_changes")
        if not isinstance(changes, list) or not changes:
            raise DecodeError("missing price changes")

        def change(row: Any) -> tuple[str, str, dict[str, Any], int | None]:
            if not isinstance(row, dict) or row.get("side") not in ("BUY", "SELL"):
                raise DecodeError("invalid book side")
            parse_level(row)
            tuple(
                map(
                    lambda key: decimal(row[key], price=True),
                    filter(lambda key: key in row, ("best_bid", "best_ask")),
                )
            )
            return "change", required_text(row, "asset_id"), row, timestamp

        return tuple(map(change, changes))
    if kind in ("last_trade_price", "tick_size_change"):
        asset = required_text(message, "asset_id")
        key = "price" if kind == "last_trade_price" else "new_tick_size"
        value = decimal(message.get(key), price=True)
        if kind == "tick_size_change" and value == 0:
            raise DecodeError("tick size must be positive")
        if kind == "last_trade_price" and "size" in message:
            decimal(message["size"])
        return (("trade" if kind == "last_trade_price" else "tick", asset, message, timestamp),)
    if kind == "market_resolved":
        assets = message.get("assets_ids")
        if (
            not isinstance(assets, list)
            or not assets
            or any(not isinstance(asset, str) or not asset for asset in assets)
        ):
            raise DecodeError("resolution missing asset IDs")
        return tuple(map(lambda asset: ("resolved", asset, message, timestamp), assets))
    return (("unknown", str(message.get("asset_id", "*")), message, timestamp),)


def normalize(frame: Frame) -> tuple[Event, ...]:
    if frame.payload == "PONG":
        return ()
    try:
        decoded = json.loads(frame.payload)
    except (json.JSONDecodeError, ValueError) as exc:
        raise DecodeError("invalid JSON frame") from exc
    messages = decoded if isinstance(decoded, list) else [decoded]
    rows = tuple(item for group in map(message_events, messages) for item in group)

    def event(indexed: tuple[int, tuple[str, str, dict[str, Any], int | None]]) -> Event:
        index, (kind, asset, payload, timestamp) = indexed
        return Event(
            frame.index,
            index,
            frame.recording_id,
            frame.connection_id,
            frame.received_ns,
            frame.monotonic_ns,
            timestamp,
            asset,
            kind,
            dumps(payload),
        )

    return tuple(map(event, enumerate(rows)))


def safe_normalize(frame: Frame) -> tuple[Event, ...]:
    """Keep bad raw input, but make its loss of book continuity explicit."""
    try:
        return normalize(frame)
    except DecodeError as exc:
        return (
            Event(
                frame.index,
                0,
                frame.recording_id,
                frame.connection_id,
                frame.received_ns,
                frame.monotonic_ns,
                None,
                "*",
                "gap",
                dumps({"reason": f"decode error: {exc}"}),
            ),
        )


def update_level(book: Book, message: dict[str, Any]) -> Book:
    side = "bids" if message["side"] == "BUY" else "asks"
    price, size = parse_level(message)
    previous = dict(book.bids if side == "bids" else book.asks)
    updated = {**previous, price: size}
    kept = filter(lambda item: item[1] > 0, updated.items())
    updated_levels = tuple(sorted(kept, reverse=side == "bids"))
    return (
        replace(book, bids=updated_levels) if side == "bids" else replace(book, asks=updated_levels)
    )


def apply_event(books: Mapping[str, Book], event: Event) -> dict[str, Book]:
    payload = json.loads(event.payload)
    if event.kind == "gap":
        targets = books.keys() if event.asset_id == "*" else (event.asset_id,)
        invalid = dict(
            map(
                lambda asset: (
                    asset,
                    books[asset]
                    if asset in books and books[asset].resolved
                    else replace(
                        books.get(asset, Book(asset)),
                        available=False,
                        reason=payload.get("reason", "coverage gap"),
                    ),
                ),
                targets,
            )
        )
        return {**books, **invalid}
    if event.kind == "unknown":
        return dict(books)
    book = books.get(event.asset_id, Book(event.asset_id))
    if event.kind == "snapshot":
        book = replace(
            book,
            bids=levels(payload["bids"], bids=True),
            asks=levels(payload["asks"], bids=False),
            available=not book.resolved,
            reason="resolved" if book.resolved else "recorded",
        )
    elif event.kind == "change" and book.available:
        book = update_level(book, payload)
    elif event.kind == "trade":
        book = replace(book, last_trade=payload["price"])
    elif event.kind == "tick":
        book = replace(book, tick_size=payload["new_tick_size"])
    elif event.kind == "resolved":
        book = replace(book, available=False, resolved=True, reason="resolved")
    return {**books, event.asset_id: book}


def apply_events(books: Mapping[str, Book], events: tuple[Event, ...]) -> dict[str, Book]:
    return reduce(apply_event, events, dict(books))


def select_events(events: tuple[Event, ...], assets: Collection[str]) -> tuple[Event, ...]:
    """Lifecycle broadcasts outside a watchlist must not create phantom books."""
    return tuple(filter(lambda event: event.asset_id == "*" or event.asset_id in assets, events))


def book_data(book: Book) -> dict[str, Any]:
    return {
        **asdict(book),
        "bids": list(map(lambda level: list(map(str, level)), book.bids)),
        "asks": list(map(lambda level: list(map(str, level)), book.asks)),
    }


def book_from_data(data: dict[str, Any]) -> Book:
    def side(name: str) -> tuple[Level, ...]:
        return tuple(map(lambda pair: (Decimal(pair[0]), Decimal(pair[1])), data[name]))

    return Book(
        data["asset_id"],
        side("bids"),
        side("asks"),
        data["available"],
        data["reason"],
        data["resolved"],
        data["tick_size"],
        data["last_trade"],
    )


def metrics(book: Book) -> dict[str, str | None]:
    bid = book.bids[0][0] if book.available and book.bids else None
    ask = book.asks[0][0] if book.available and book.asks else None
    return {
        "best_bid": str(bid) if bid is not None else None,
        "best_ask": str(ask) if ask is not None else None,
        "midpoint": str((bid + ask) / 2) if bid is not None and ask is not None else None,
        "spread": str(ask - bid) if bid is not None and ask is not None else None,
    }
