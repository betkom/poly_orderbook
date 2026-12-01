"""Public position economics at the boundary; pure wallet aggregation in the core."""

from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from itertools import groupby
from typing import Any

import httpx

DATA_API = "https://data-api.polymarket.com"
ADDRESS = re.compile(r"0x[0-9a-fA-F]{40}")
CONDITION = re.compile(r"0x[0-9a-fA-F]{64}")


@dataclass(frozen=True)
class Position:
    wallet: str
    token: str
    name: str
    realized: Decimal
    unrealized: Decimal


@dataclass(frozen=True)
class Trader:
    wallet: str
    name: str
    realized: Decimal = Decimal(0)
    unrealized: Decimal = Decimal(0)
    positions: int = 0

    @property
    def total(self) -> Decimal:
        return self.realized + self.unrealized


@dataclass(frozen=True)
class TraderSnapshot:
    condition: str
    traders: tuple[Trader, ...]
    position_count: int
    complete: bool
    fetched_at: str


def amount(value: Any) -> Decimal:
    try:
        result = Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError("Position economics contain an invalid amount") from exc
    if not result.is_finite():
        raise ValueError("Position economics must be finite")
    return result


def parse_position(row: dict[str, Any], condition: str) -> Position:
    wallet, token = row.get("proxy_wallet"), row.get("token_id")
    if row.get("condition_id", "").lower() != condition.lower():
        raise ValueError("Position response contains another market")
    if not isinstance(wallet, str) or not ADDRESS.fullmatch(wallet):
        raise ValueError("Position response contains an invalid wallet")
    if not isinstance(token, str) or not token:
        raise ValueError("Position response contains an invalid outcome token")
    name = row.get("name") or ""
    if not isinstance(name, str):
        raise ValueError("Position response contains an invalid trader name")
    return Position(
        wallet.lower(), token, name, amount(row["realized_pnl"]), amount(row["unrealized_pnl"])
    )


def aggregate(positions: tuple[Position, ...]) -> tuple[Trader, ...]:
    # A wallet can own both outcomes. Add its position economics before ranking it.
    keys = tuple(map(lambda item: (item.wallet, item.token), positions))
    if len(set(keys)) != len(keys):
        raise ValueError("Positions changed during pagination; refresh to avoid double counting")

    def combine(group: tuple[str, Any]) -> Trader:
        wallet, values = group
        rows = tuple(values)
        return Trader(
            wallet,
            next(filter(None, map(lambda item: item.name, rows)), ""),
            sum(map(lambda item: item.realized, rows), Decimal(0)),
            sum(map(lambda item: item.unrealized, rows), Decimal(0)),
            len(rows),
        )

    grouped = groupby(sorted(positions, key=lambda item: item.wallet), key=lambda item: item.wallet)
    return tuple(sorted(map(combine, grouped), key=lambda item: (-item.total, item.wallet)))


def ranked(
    traders: tuple[Trader, ...], metric: str, winners: bool, limit: int = 10
) -> tuple[Trader, ...]:
    if metric not in ("total", "realized", "unrealized"):
        raise ValueError("Unknown profit/loss metric")
    eligible = filter(
        lambda item: getattr(item, metric) > 0 if winners else getattr(item, metric) < 0, traders
    )
    return tuple(
        sorted(
            eligible, key=lambda item: ((-1 if winners else 1) * getattr(item, metric), item.wallet)
        )
    )[:limit]


async def position_pages(
    client: httpx.AsyncClient,
    condition: str,
    status: str,
    max_pages: int,
    cursor: str | None = None,
    seen: frozenset[str] = frozenset(),
) -> tuple[tuple[Position, ...], bool]:
    params = {
        "condition": condition,
        "status": status,
        "sort_by": "TOTAL_PNL",
        "sort_direction": "DESC",
    }
    if cursor:
        params["cursor"] = cursor
    else:
        params["limit"] = "1000"
    response = await client.get(f"{DATA_API}/v2/positions", params=params)
    response.raise_for_status()
    page = response.json()
    rows, pagination = page["data"], page["pagination"]
    if not isinstance(rows, list) or not isinstance(pagination.get("has_more"), bool):
        raise ValueError("Invalid positions page")
    positions = tuple(map(lambda row: parse_position(row, condition), rows))
    if not pagination["has_more"]:
        return positions, True
    following = pagination.get("next_cursor")
    if not isinstance(following, str) or not following or following in seen:
        raise ValueError("Invalid or repeated positions cursor")
    if max_pages == 1:
        return positions, False
    rest, complete = await position_pages(
        client, condition, status, max_pages - 1, following, seen | {following}
    )
    return positions + rest, complete


async def fetch_traders(
    condition: str, client: httpx.AsyncClient, max_pages: int = 20
) -> TraderSnapshot:
    if not CONDITION.fullmatch(condition) or not 1 <= max_pages <= 50:
        raise ValueError("Expected a market condition ID and between 1 and 50 pages")
    # OPEN and CLOSED are disjoint positions, both necessary for lifetime PnL.
    # Use the API's default dust boundary for both; moving it could overlap the sets.
    async with asyncio.timeout(60):
        groups = await asyncio.gather(
            *map(
                lambda status: position_pages(client, condition, status, max_pages),
                ("OPEN", "CLOSED"),
            )
        )
    positions = tuple(position for rows, _ in groups for position in rows)
    return TraderSnapshot(
        condition,
        aggregate(positions),
        len(positions),
        all(map(lambda group: group[1], groups)),
        datetime.now(UTC).isoformat(timespec="seconds"),
    )
