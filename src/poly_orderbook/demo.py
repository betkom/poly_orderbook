"""Synthetic, deterministic data for learning and offline demonstrations."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

from poly_orderbook import journal
from poly_orderbook.archive import seal_pending
from poly_orderbook.config import Config
from poly_orderbook.domain import dumps
from poly_orderbook.markets import Market

DEMO_MARKET = Market(
    "demo",
    "synthetic-example",
    "Synthetic example: will the event occur?",
    ("demo-yes", "demo-no"),
    ("Yes", "No"),
    "synthetic",
)


def messages_at(second: int) -> tuple[dict[str, object], ...]:
    def snapshot(asset: str) -> dict[str, object]:
        def level(index: int, ask: bool) -> dict[str, str]:
            price = (
                Decimal("0.55") + Decimal(index) / 100
                if ask
                else (Decimal("0.45") - Decimal(index) / 100)
            )
            return {"price": str(price), "size": str(10 + index * 3 + second % 11)}

        return {
            "event_type": "book",
            "asset_id": asset,
            "bids": list(map(lambda index: level(index, False), range(20))),
            "asks": list(map(lambda index: level(index, True), range(20))),
        }

    if second in (0, 80):
        return tuple(map(snapshot, DEMO_MARKET.asset_ids))
    if second == 60:
        return ({"__control__": "gap", "reason": "synthetic disconnect"},)
    if 60 < second < 80:
        return ()
    if second == 180:
        return ({"event_type": "market_resolved", "assets_ids": DEMO_MARKET.asset_ids},)
    if second == 120:
        return tuple(
            map(
                lambda asset: {
                    "event_type": "tick_size_change",
                    "asset_id": asset,
                    "new_tick_size": "0.001",
                },
                DEMO_MARKET.asset_ids,
            )
        )
    updates: tuple[dict[str, object], ...] = (
        {
            "event_type": "price_change",
            "timestamp": str(second * 1000),
            "price_changes": list(
                map(
                    lambda asset: {
                        "asset_id": asset,
                        "side": "BUY",
                        "price": "0.45",
                        "size": str(5 + second % 30),
                    },
                    DEMO_MARKET.asset_ids,
                )
            ),
        },
    )
    trades: tuple[dict[str, object], ...] = (
        (
            {
                "event_type": "last_trade_price",
                "asset_id": "demo-yes",
                "price": str(Decimal("0.46") + Decimal(second % 8) / 100),
                "size": "2",
            },
        )
        if second % 5 == 0
        else ()
    )
    return updates + trades


def create_demo(config: Config) -> str:
    journal.initialize(config.journal)
    recording_id = "demo-" + uuid4().hex[:12]
    start_ns = int(datetime(2026, 1, 1, tzinfo=UTC).timestamp()) * 1_000_000_000
    journal.start_recording(config.journal, recording_id, start_ns, (DEMO_MARKET.data(),))
    tuple(
        map(
            lambda second: journal.append_frame(
                config.journal,
                recording_id,
                "demo-before" if second < 80 else "demo-after",
                start_ns + second * 1_000_000_000,
                second * 1_000_000_000,
                dumps(messages_at(second)),
            ),
            filter(lambda second: bool(messages_at(second)), range(181)),
        )
    )
    end_ns = start_ns + 180 * 1_000_000_000
    journal.finish_recording(config.journal, recording_id, end_ns)
    seal_pending(config, force=True, now_ns=end_ns)
    return recording_id
