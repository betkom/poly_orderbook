"""Local recording metadata, including sessions without committed replay batches."""

from __future__ import annotations

import json
from dataclasses import dataclass

from poly_orderbook import journal
from poly_orderbook.config import Config
from poly_orderbook.markets import Market, restore_market


@dataclass(frozen=True)
class RecordingSession:
    recording_id: str
    markets: tuple[Market, ...]
    started_ns: int
    ended_ns: int | None
    latest_frame_ns: int | None

    def includes(self, market_id: str) -> bool:
        return any(market.market_id == market_id for market in self.markets)

    def receiving(self, now_ns: int) -> bool:
        return (
            self.ended_ns is None
            and self.latest_frame_ns is not None
            and 0 <= now_ns - self.latest_frame_ns <= 40_000_000_000
        )


def recording_sessions(config: Config) -> tuple[RecordingSession, ...]:
    if not config.journal.exists():
        return ()
    with journal.database(config.journal) as connection:
        rows = connection.execute("""
            SELECT r.*, (SELECT received_ns FROM frames f
                WHERE f.recording_id=r.id ORDER BY idx DESC LIMIT 1) AS latest_frame_ns
            FROM recordings r ORDER BY started_ns
        """).fetchall()
    return tuple(
        map(
            lambda row: RecordingSession(
                row["id"],
                tuple(map(restore_market, json.loads(row["markets_json"]))),
                row["started_ns"],
                row["ended_ns"],
                row["latest_frame_ns"],
            ),
            rows,
        )
    )
