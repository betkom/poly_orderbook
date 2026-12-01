"""Polymarket metadata integration; URLs are identifiers, never arbitrary fetch targets."""

from __future__ import annotations

import asyncio
import json
import re
from dataclasses import asdict, dataclass, replace
from decimal import Decimal, InvalidOperation
from functools import reduce
from typing import Any
from urllib.parse import urlparse

import httpx

GAMMA = "https://gamma-api.polymarket.com"


@dataclass(frozen=True)
class Market:
    market_id: str
    slug: str
    question: str
    asset_ids: tuple[str, str]
    outcomes: tuple[str, str]
    protocol: str
    closed: bool = False
    condition_id: str = ""
    category: str = ""
    volume_24h: str = "0"

    def data(self) -> dict[str, Any]:
        return asdict(self)


def restore_market(data: dict[str, Any]) -> Market:
    """Restore saved metadata, including archives written before optional fields existed."""
    return Market(
        data["market_id"],
        data["slug"],
        data["question"],
        tuple(data["asset_ids"]),
        tuple(data["outcomes"]),
        data["protocol"],
        data.get("closed", False),
        data.get("condition_id", ""),
        data.get("category", ""),
        data.get("volume_24h", "0"),
    )


def parse_identifier(value: str) -> tuple[str, str | None]:
    if "://" not in value:
        slug, event = value, None
    else:
        parsed = urlparse(value)
        if parsed.scheme != "https" or parsed.hostname not in (
            "polymarket.com",
            "www.polymarket.com",
        ):
            raise ValueError("use a polymarket.com HTTPS URL or a market slug")
        parts = tuple(filter(None, parsed.path.split("/")))
        if len(parts) not in (2, 3) or parts[0] not in ("event", "market"):
            raise ValueError("expected /event/<slug>[/<market-slug>] or /market/<slug>")
        slug, event = parts[-1], parts[1] if parts[0] == "event" and len(parts) == 2 else None
    if not re.fullmatch(r"[a-zA-Z0-9_-]+", slug):
        raise ValueError("invalid market slug")
    return slug, event


def json_array(value: Any) -> list[Any]:
    decoded = json.loads(value) if isinstance(value, str) else value
    if not isinstance(decoded, list):
        raise ValueError("expected metadata array")
    return decoded


def parse_market(row: dict[str, Any]) -> Market:
    outcomes_value = row.get("outcomes")
    modern = row.get("version") == "v2"
    if isinstance(outcomes_value, dict):
        labels = ("Yes", "No")
        values = tuple(map(lambda key: outcomes_value.get(key, {}), ("yes", "no")))
        assets = tuple(
            map(lambda item: item.get("positionId") if modern else item.get("tokenId"), values)
        )
    else:
        labels = tuple(json_array(outcomes_value))
        # Legacy markets can publish both identifiers during migration. They are not
        # interchangeable: selecting the wrong one yields a valid but empty subscription.
        ids = (
            (row.get("positionIds") or row.get("clobTokenIds"))
            if modern
            else row.get("clobTokenIds")
        )
        assets = tuple(json_array(ids))
    if (
        len(assets) != 2
        or len(labels) != 2
        or any(not isinstance(asset, str) or not asset for asset in assets)
        or any(not isinstance(label, str) or not label for label in labels)
    ):
        raise ValueError("only binary markets with two explicit outcome asset IDs are supported")
    return Market(
        str(row["id"]),
        row["slug"],
        row.get("question", row["slug"]),
        (assets[0], assets[1]),
        (labels[0], labels[1]),
        str(row.get("version", "unspecified")),
        bool(row.get("closed", False)),
        str(row.get("conditionId") or ""),
        volume_24h=str(row.get("volume24hr") or 0),
    )


async def get_json(client: httpx.AsyncClient, path: str) -> Any:
    response = await client.get(f"{GAMMA}{path}")
    response.raise_for_status()
    return response.json()


async def discover(client: httpx.AsyncClient, value: str) -> tuple[Market, ...]:
    slug, event = parse_identifier(value)
    if event:
        data = await get_json(client, f"/events/slug/{event}")
        return tuple(map(parse_market, data.get("markets", [])))
    try:
        data = await get_json(client, f"/markets/slug/{slug}")
        return (parse_market(data),)
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code != 404:
            raise
        data = await get_json(client, f"/events/slug/{slug}")
        return tuple(map(parse_market, data.get("markets", [])))


async def resolve_watchlist(
    client: httpx.AsyncClient, values: tuple[str, ...]
) -> tuple[Market, ...]:
    if not values or len(values) > 10:
        raise ValueError("configure between 1 and 10 market URLs or slugs")
    groups = await asyncio.gather(*map(lambda value: discover(client, value), values))
    if any(len(group) != 1 for group in groups):
        raise ValueError(
            "event contains multiple markets; run `poly_orderbook markets` and select market slugs"
        )
    markets = tuple(map(lambda group: group[0], groups))
    if len({market.market_id for market in markets}) != len(markets):
        raise ValueError("watchlist resolves to duplicate markets")
    if any(market.closed for market in markets):
        raise ValueError("watchlist contains closed markets; select active markets")
    if len({asset for market in markets for asset in market.asset_ids}) != 2 * len(markets):
        raise ValueError("watchlist contains duplicate outcome IDs")
    return markets


@dataclass(frozen=True)
class WatchlistEntry:
    identifier: str
    markets: tuple[Market, ...] = ()
    error: str | None = None


async def inspect_watchlist(values: tuple[str, ...]) -> tuple[WatchlistEntry, ...]:
    """Inspect entries independently so one bad URL does not hide the rest of the list."""
    async with httpx.AsyncClient(timeout=20) as client:

        async def inspect(value: str) -> WatchlistEntry:
            try:
                return WatchlistEntry(value, await discover(client, value))
            except (httpx.HTTPError, ValueError, KeyError, TypeError):
                return WatchlistEntry(
                    value, error="Could not load this URL. Check it and try again."
                )

        return tuple(await asyncio.gather(*map(inspect, values)))


CATEGORIES = ("tech", "sports", "politics")


def eligible_market(row: dict[str, Any], category: str) -> Market | None:
    if not (
        row.get("active")
        and not row.get("closed")
        and row.get("acceptingOrders")
        and row.get("enableOrderBook")
    ):
        return None
    try:
        market = parse_market(row)
        volume = Decimal(market.volume_24h)
        if not volume.is_finite() or volume < 0:
            return None
        return replace(market, category=category)
    except (ValueError, KeyError, TypeError, InvalidOperation):
        # Category listings can contain unsupported nonbinary contracts.
        return None


async def top_category_markets(client: httpx.AsyncClient) -> tuple[Market, ...]:
    """Pick nine distinct binary contracts, ordered by 24-hour volume in each category.

    Category priority breaks overlapping tags: tech, sports, then politics.
    Freeze the result at recorder startup; rotation requires a new recording.
    """

    async def category_markets(category: str, previous: tuple[Market, ...]) -> tuple[Market, ...]:
        tag = await get_json(client, f"/tags/slug/{category}")

        async def page(offset: int, chosen: tuple[Market, ...]) -> tuple[Market, ...]:
            response = await client.get(
                f"{GAMMA}/markets",
                params={
                    "tag_id": str(tag["id"]),
                    "closed": "false",
                    "active": "true",
                    "order": "volume24hr",
                    "ascending": "false",
                    "limit": "100",
                    "offset": str(offset),
                },
            )
            response.raise_for_status()
            rows = response.json()
            if not isinstance(rows, list):
                raise ValueError(f"Invalid {category} market listing")
            candidates = tuple(filter(None, map(lambda row: eligible_market(row, category), rows)))

            def add(result: tuple[Market, ...], market: Market) -> tuple[Market, ...]:
                existing = previous + result
                duplicate = any(
                    item.market_id == market.market_id
                    or set(item.asset_ids) & set(market.asset_ids)
                    for item in existing
                )
                return result if duplicate or len(result) == 3 else result + (market,)

            selected = reduce(add, candidates, chosen)
            if len(selected) == 3:
                return selected
            if len(rows) < 100 or offset >= 900:
                raise ValueError(
                    f"Could not find three distinct tradable binary markets in {category}"
                )
            return await page(offset + 100, selected)

        return await page(0, ())

    async def collect(
        remaining: tuple[str, ...], selected: tuple[Market, ...]
    ) -> tuple[Market, ...]:
        if not remaining:
            return selected
        group = await category_markets(remaining[0], selected)
        return await collect(remaining[1:], selected + group)

    async with asyncio.timeout(60):
        return await collect(CATEGORIES, ())


async def select_markets(
    client: httpx.AsyncClient, values: tuple[str, ...], automatic: bool
) -> tuple[Market, ...]:
    return (
        await top_category_markets(client) if automatic else await resolve_watchlist(client, values)
    )
