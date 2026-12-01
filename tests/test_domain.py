import json
from decimal import Decimal

import pytest

from poly_orderbook.domain import (
    Book,
    DecodeError,
    Frame,
    apply_events,
    metrics,
    normalize,
    safe_normalize,
    select_events,
)


def frame(message, index=1):
    return Frame(
        index,
        "test-recording",
        "test-connection",
        index * 1_000_000_000,
        index * 1_000_000_000,
        json.dumps(message),
    )


def snapshot(asset="yes", bids=None, asks=None):
    return {
        "event_type": "book",
        "asset_id": asset,
        "timestamp": "1000",
        "bids": bids if bids is not None else [{"price": "0.40", "size": "10"}],
        "asks": asks if asks is not None else [{"price": "0.60", "size": "20"}],
    }


def change(price="0.40", size="3", side="BUY", asset="yes"):
    return {
        "event_type": "price_change",
        "timestamp": "900",
        "price_changes": [{"asset_id": asset, "price": price, "size": size, "side": side}],
    }


def test_reducer_is_pure_and_uses_absolute_quantity():
    original = apply_events({}, normalize(frame(snapshot())))
    updated = apply_events(original, normalize(frame(change(size="0.123456789123456789"), 2)))
    assert original["yes"].bids == ((Decimal("0.4"), Decimal("10")),)
    assert updated["yes"].bids == ((Decimal("0.4"), Decimal("0.123456789123456789")),)
    assert metrics(updated["yes"])["spread"] == "0.20"


def test_zero_deletes_and_snapshot_replaces():
    state = apply_events({}, normalize(frame(snapshot())))
    state = apply_events(state, normalize(frame(change(size="0"), 2)))
    assert state["yes"].bids == ()
    state = apply_events(state, normalize(frame(snapshot(bids=[], asks=[]), 3)))
    assert state["yes"].available and state["yes"].asks == ()


def test_gap_requires_snapshot_and_trade_does_not_change_depth():
    state = apply_events({}, normalize(frame(snapshot())))
    gap = frame({"__control__": "gap", "reason": "disconnected"}, 2)
    state = apply_events(state, normalize(gap))
    state = apply_events(state, normalize(frame(change(size="99"), 3)))
    assert not state["yes"].available
    assert metrics(state["yes"])["best_bid"] is None
    assert state["yes"].bids[0][1] == 10
    trade = {"event_type": "last_trade_price", "asset_id": "yes", "price": "0.5"}
    state = apply_events(state, normalize(frame([snapshot(), trade], 4)))
    assert state["yes"].available and state["yes"].bids[0][1] == 10
    assert state["yes"].last_trade == "0.5"


@pytest.mark.parametrize(
    "message",
    [
        change(size="-1"),
        change(price="NaN"),
        change(side="OTHER"),
        snapshot(bids=[{"price": "0.4", "size": "1"}, {"price": "0.40", "size": "2"}]),
        {"event_type": "book", "asset_id": "yes"},
    ],
)
def test_bad_book_frames_are_rejected_atomically(message):
    bad = frame([snapshot(), message])
    with pytest.raises(DecodeError):
        normalize(bad)
    assert [event.kind for event in safe_normalize(bad)] == ["gap"]


def test_batched_event_order_empty_books_tick_and_resolution():
    events = normalize(
        frame(
            [
                change(),
                snapshot(),
                change(size="4"),
                {"event_type": "tick_size_change", "asset_id": "yes", "new_tick_size": "0.001"},
                {"event_type": "market_resolved", "assets_ids": ["yes", "no"]},
            ]
        )
    )
    assert tuple(map(lambda event: event.event_index, events)) == tuple(range(6))
    state = apply_events({"yes": Book("yes")}, events)
    assert state["yes"].bids[0][1] == 4
    assert state["yes"].tick_size == "0.001"
    assert state["yes"].resolved and not state["yes"].available
    assert state["no"].resolved


def test_heartbeat_and_unknown_events_preserve_book_and_allow_later_updates():
    original = apply_events({}, normalize(frame(snapshot())))
    assert normalize(Frame(2, "r", "c", 2, 2, "PONG")) == ()
    unknown = normalize(frame({"event_type": "future"}, 3))
    assert tuple(event.kind for event in unknown) == ("unknown",)
    assert apply_events(original, unknown) == original
    updated = apply_events(
        original, normalize(frame([{"event_type": "future"}, change(size="2")], 4))
    )
    assert updated["yes"].available
    assert updated["yes"].bids == ((Decimal("0.4"), Decimal("2")),)
    assert original["yes"].bids == ((Decimal("0.4"), Decimal("10")),)


def test_lifecycle_broadcasts_are_limited_to_watchlist():
    events = normalize(frame({"event_type": "market_resolved", "assets_ids": ["yes", "unwatched"]}))
    assert tuple(map(lambda event: event.asset_id, select_events(events, ("yes",)))) == ("yes",)
