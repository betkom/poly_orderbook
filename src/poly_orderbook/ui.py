"""A local replay workbench. Presentation converts decimals to floats only for plotting."""

from __future__ import annotations

import asyncio
import json
import os
import shlex
import time
from bisect import bisect_right
from dataclasses import replace
from datetime import UTC, datetime
from itertools import accumulate
from pathlib import Path
from typing import Any

import httpx
import plotly.graph_objects as go
import streamlit as st

from poly_orderbook.config import Config, load_config
from poly_orderbook.domain import Book, metrics
from poly_orderbook.markets import (
    Market,
    WatchlistEntry,
    discover,
    inspect_watchlist,
    restore_market,
    top_category_markets,
)
from poly_orderbook.recordings import recording_sessions
from poly_orderbook.replay import (
    Point,
    catalog,
    coverage,
    metric_rows,
    playback_delays,
    read_events,
    replay_at,
    timeline,
)
from poly_orderbook.s3 import refresh_catalog
from poly_orderbook.timestamps import format_timestamp
from poly_orderbook.timestamps import parse_timestamp as timestamp
from poly_orderbook.traders import Trader, TraderSnapshot, fetch_traders, ranked


def utc(ns: int) -> datetime:
    return datetime.fromtimestamp(ns / 1e9, UTC)


def number(value: str | None) -> float | None:
    return float(value) if value is not None else None


def depth_chart(book: Book) -> Any:
    figure = go.Figure()

    def add(side: str, color: str) -> None:
        levels = getattr(book, side) if book.available else ()
        sizes = tuple(map(lambda level: float(level[1]), levels))
        figure.add_trace(
            go.Scatter(
                x=list(map(lambda level: float(level[0]), levels)),
                y=list(accumulate(sizes)),
                name=side.capitalize(),
                mode="lines",
                fill="tozeroy",
                line={"color": color, "shape": "hv"},
            )
        )

    tuple(map(lambda pair: add(*pair), (("bids", "#2a9d8f"), ("asks", "#e76f51"))))
    figure.update_layout(
        height=320,
        margin={"l": 10, "r": 10, "t": 10, "b": 10},
        xaxis_title="Price ($)",
        yaxis_title="Cumulative contracts",
        legend={"orientation": "h"},
    )
    return figure


@st.cache_data(max_entries=4, show_spinner="Reconstructing recorded frames…")
def load_window(
    config: Config, recording: str, asset: str, start: int, end: int, signature: tuple[str, ...]
) -> tuple[Point, ...]:
    del signature  # Manifest IDs invalidate cached windows when a new batch is committed.
    available = tuple(filter(lambda item: item["recording_id"] == recording, catalog(config)))
    overlapping = tuple(
        filter(
            lambda item: (
                item["recording_id"] == recording
                and item["start_ns"] <= end
                and item["end_ns"] >= start
            ),
            available,
        )
    )
    following = tuple(filter(lambda item: item["start_ns"] > end, available))[:1]
    manifests = overlapping + following
    seed = replay_at(config, asset, start - 1, recording)
    later_events = tuple(
        filter(lambda event: event.received_ns >= start, read_events(config, manifests, asset))
    )
    events = tuple(filter(lambda event: event.received_ns <= end, later_events))
    recorded = timeline(events, asset, seed)
    points = (
        recorded
        if recorded and recorded[0].received_ns == start
        else ((Point(0, start, start, "initial", seed),) + recorded)
    )
    observed_end = max(map(lambda event: event.received_ns, later_events), default=end)
    intervals = coverage(later_events, asset, start, max(end, observed_end), seed)

    def mark_gap(point: Point) -> Point:
        interval = next(
            filter(lambda item: item.start_ns <= point.received_ns < item.end_ns, intervals), None
        )
        return (
            replace(point, book=replace(point.book, available=False, reason=interval.reason))
            if (interval is not None and not interval.available)
            else point
        )

    return tuple(map(mark_gap, points))


def price_chart(points: tuple[Point, ...], current_ns: int) -> Any:
    rows = metric_rows(points)
    x = list(map(lambda row: utc(row["received_ns"]), rows))
    figure = go.Figure()

    def add(pair: tuple[str, str]) -> None:
        key, label = pair
        figure.add_trace(
            go.Scatter(
                x=x,
                y=list(map(lambda row: number(row[key]), rows)),
                name=label,
                connectgaps=False,
                mode="lines",
                line={"shape": "hv"},
            )
        )

    tuple(map(add, (("best_bid", "Best bid"), ("best_ask", "Best ask"), ("midpoint", "Midpoint"))))
    trades = tuple(filter(lambda row: row["trade"] is not None, rows))
    figure.add_trace(
        go.Scatter(
            x=list(map(lambda row: utc(row["received_ns"]), trades)),
            y=list(map(lambda row: number(row["trade"]), trades)),
            name="Trades",
            mode="markers",
            marker={"size": 6},
        )
    )
    figure.add_shape(
        type="line",
        x0=utc(current_ns),
        x1=utc(current_ns),
        y0=0,
        y1=1,
        yref="paper",
        line={"color": "#8995a6", "dash": "dot"},
    )
    figure.update_layout(
        height=300,
        margin={"l": 10, "r": 10, "t": 10, "b": 10},
        yaxis_title="Price ($)",
        legend={"orientation": "h"},
    )
    return figure


def draw_book(book: Book) -> None:
    columns = st.columns(4)
    tuple(
        map(
            lambda pair: pair[1].metric(
                pair[0].replace("_", " ").title(), metrics(book)[pair[0]] or "—"
            ),
            zip(("best_bid", "best_ask", "midpoint", "spread"), columns, strict=True),
        )
    )
    if not book.available:
        st.warning(f"Book unavailable · {book.reason}")
    else:
        st.caption("Recorded coverage · exchange completeness cannot be guaranteed")
    left, right = st.columns([2, 1])
    with left:
        st.caption(
            "One outcome only · cumulative contracts add the shares at successive price levels."
        )
        st.plotly_chart(depth_chart(book), width="stretch")
    with right:
        st.caption("Top 20 levels · exact decimal values")
        bids = book.bids[:20] if book.available else ()
        asks = book.asks[:20] if book.available else ()
        rows = tuple(
            map(
                lambda index: {
                    "Bid": str(bids[index][0]) if index < len(bids) else "",
                    "Size": str(bids[index][1]) if index < len(bids) else "",
                    "Ask": str(asks[index][0]) if index < len(asks) else "",
                    "Ask size": str(asks[index][1]) if index < len(asks) else "",
                },
                range(max(len(bids), len(asks))),
            )
        )
        st.dataframe(list(rows), hide_index=True, width="stretch", height=320)


def explorer(points: tuple[Point, ...]) -> None:
    if len(points) < 2:
        st.info("No recorded events in this window. Try a wider time range.")
        return
    st.session_state.setdefault("position", 0)
    st.session_state.setdefault("playing", False)
    st.session_state.position = min(st.session_state.position, len(points) - 1)
    controls = st.columns([1, 1, 1, 2])
    if controls[0].button("Pause" if st.session_state.playing else "Play", width="stretch"):
        st.session_state.playing = not st.session_state.playing
        st.session_state.anchor_position = st.session_state.position
        st.session_state.anchor_time = time.monotonic()
    if controls[1].button("← Frame", width="stretch"):
        st.session_state.position = max(0, st.session_state.position - 1)
        st.session_state.playing = False
    if controls[2].button("Frame →", width="stretch"):
        st.session_state.position = min(len(points) - 1, st.session_state.position + 1)
        st.session_state.playing = False

    def reset_anchor() -> None:
        st.session_state.anchor_position = st.session_state.position
        st.session_state.anchor_time = time.monotonic()

    speed = controls[3].selectbox(
        "Playback speed",
        (1, 5, 20),
        format_func=lambda value: f"{value}×",
        on_change=reset_anchor,
    )
    offsets = tuple(accumulate(playback_delays(points, speed)))

    jump_text = st.text_input("Jump to UTC timestamp", format_timestamp(points[0].received_ns))
    if st.button("Jump"):
        target = timestamp(jump_text)
        receipts = tuple(map(lambda point: point.received_ns, points))
        st.session_state.position = max(0, min(len(points) - 1, bisect_right(receipts, target) - 1))
        st.session_state.playing = False

    def seek_changed() -> None:
        st.session_state.position = st.session_state.seek
        st.session_state.playing = False

    auto_play = st.session_state.playing

    @st.fragment(run_every=0.25 if auto_play else None)
    def player() -> None:
        if st.session_state.playing:
            anchor = st.session_state.anchor_position
            elapsed = time.monotonic() - st.session_state.anchor_time
            st.session_state.position = min(
                len(points) - 1, bisect_right(offsets, offsets[anchor] + elapsed) - 1
            )
            if st.session_state.position == len(points) - 1:
                st.session_state.playing = False
        if auto_play and not st.session_state.playing:
            st.rerun()
        st.session_state.seek = st.session_state.position
        st.slider("Seek to recorded frame", 0, len(points) - 1, key="seek", on_change=seek_changed)
        point = points[st.session_state.position]
        st.caption(f"{utc(point.received_ns).isoformat()} · frame {point.frame_index}")
        draw_book(point.book)
        st.plotly_chart(price_chart(points, point.received_ns), width="stretch")
        rows = metric_rows(points)
        st.line_chart(
            list(
                map(
                    lambda row: {
                        "UTC": utc(row["received_ns"]).isoformat(),
                        "Spread": number(row["spread"]),
                    },
                    rows,
                )
            ),
            x="UTC",
            y="Spread",
            height=180,
        )

    player()


@st.cache_data(ttl=300, show_spinner=False)
def check_watchlist(values: tuple[str, ...]) -> tuple[WatchlistEntry, ...]:
    return asyncio.run(inspect_watchlist(values))


def configured_watchlist(config: Config, path: Path) -> None:
    if not config.markets:
        return
    with st.expander(f"Configured watchlist ({len(config.markets)})", expanded=True):
        st.caption(f"Loaded from {path.resolve()}")
        st.dataframe(
            list(map(lambda value: {"Configured URL or slug": value}, config.markets)),
            hide_index=True,
            width="stretch",
        )
        st.info(
            "These entries configure the recorder. The replay market selector "
            "contains only saved recordings; adding a URL does not start recording."
        )
        if st.session_state.get("checked_values") != config.markets:
            st.session_state.checked_entries = ()
        if st.button("Check watchlist"):
            with st.spinner("Checking public market metadata…"):
                st.session_state.checked_entries = check_watchlist(config.markets)
                st.session_state.checked_values = config.markets
        entries = st.session_state.get("checked_entries", ())

        def select(entry: WatchlistEntry) -> tuple[Market, ...]:
            st.markdown(f"**{entry.identifier}**")
            if entry.error:
                st.warning(entry.error)
                return ()
            opened = tuple(filter(lambda market: not market.closed, entry.markets))
            st.caption(f"{len(entry.markets)} contracts · {len(opened)} open")
            if not opened:
                st.warning("No open contracts for this entry. Choose an active market to record.")
                return ()
            if len(entry.markets) > 1:
                st.warning(
                    "This is an event page with multiple contracts. Select the specific "
                    "contracts you want to record."
                )
            return tuple(
                st.multiselect(
                    "Contracts to record",
                    opened,
                    default=opened if len(entry.markets) == 1 else (),
                    format_func=lambda market: market.question,
                    max_selections=10,
                    key=f"contracts-{entry.identifier}",
                )
            )

        chosen = tuple(market for group in map(select, entries) for market in group)
        slugs = tuple(dict.fromkeys(map(lambda market: market.slug, chosen)))
        if len(slugs) > 10:
            st.warning("Select at most 10 contracts across the whole watchlist.")
        elif slugs:
            st.caption(
                f"Copy this markets array into {path.name}. Your file is not changed automatically."
            )
            st.code("markets = " + json.dumps(slugs, indent=2), language="toml")
        st.caption(
            "After selecting specific market contracts in the configuration, "
            "start the recorder in another terminal:"
        )
        st.code(
            shlex.join(("uv", "run", "poly_orderbook", "record", "--config", str(path.resolve()))),
            language="bash",
        )
        st.caption(
            "Refresh archives after a batch seals, or stop the recorder to seal immediately."
        )


@st.cache_data(ttl=300, show_spinner="Finding top markets by 24-hour volume…")
def automatic_markets() -> tuple[Market, ...]:
    async def load() -> tuple[Market, ...]:
        async with httpx.AsyncClient(timeout=20) as client:
            return await top_category_markets(client)

    return asyncio.run(load())


@st.cache_data(ttl=60, max_entries=20, show_spinner="Loading open and closed trader positions…")
def trader_snapshot(market: Market) -> TraderSnapshot:
    async def load() -> TraderSnapshot:
        async with httpx.AsyncClient(timeout=20) as client:
            condition = market.condition_id
            if not condition:
                matches = await discover(client, market.slug)
                matching = next(
                    filter(lambda item: item.market_id == market.market_id, matches), None
                )
                if matching is None:
                    raise ValueError("Could not resolve this recorded market")
                condition = matching.condition_id
            return await fetch_traders(condition, client)

    return asyncio.run(load())


def saved_markets(manifests: tuple[dict[str, Any], ...]) -> tuple[Market, ...]:
    markets = {
        item["market_id"]: restore_market(item)
        for manifest in manifests
        for item in manifest["markets"]
    }
    return tuple(sorted(markets.values(), key=lambda item: item.question))


def choose_market(
    markets: tuple[Market, ...], page: str, labels: dict[str, str] | None = None
) -> Market:
    """Keep market identity across pages without carrying a stale dropdown value."""
    preferred = st.session_state.get("selected_market_id")
    key = f"market-{page}"
    if (
        st.session_state.get("market_picker_page") != page
        or st.session_state.get(key) not in markets
    ):
        st.session_state[key] = next(
            filter(lambda item: item.market_id == preferred, markets), markets[0]
        )
    market = st.selectbox(
        "Market",
        markets,
        key=key,
        format_func=lambda item: (
            f"{item.question} · {labels[item.market_id]}" if labels else item.question
        ),
    )
    st.session_state.market_picker_page = page
    st.session_state.selected_market_id = market.market_id
    return market


def market_table(markets: tuple[Market, ...]) -> None:
    st.dataframe(
        list(
            map(
                lambda market: {
                    "Category": market.category.title() or "Manual",
                    "Market": market.question,
                    "24h volume (USDC)": float(market.volume_24h),
                },
                markets,
            )
        ),
        hide_index=True,
        width="stretch",
        column_config={
            "24h volume (USDC)": st.column_config.NumberColumn(format="dollar"),
        },
    )


def draw_traders(snapshot: TraderSnapshot) -> None:
    st.caption(
        f"Public position data · fetched {snapshot.fetched_at} · "
        f"{len(snapshot.traders):,} wallets · {snapshot.position_count:,} positions"
    )
    if not snapshot.complete:
        st.warning(
            "Partial coverage: reached the limit of 20 pages per position status. "
            "Totals use fetched positions only; a wallet's other outcome may be missing. "
            "Its profit/loss and rank can change when all positions are included."
        )
    else:
        st.caption("All available API pages loaded · includes open and exited positions.")
    st.caption("Lifetime profit/loss · this market only · both outcomes · USDC")
    metric = st.radio(
        "Rank traders by",
        ("total", "realized", "unrealized"),
        horizontal=True,
        format_func=lambda value: {
            "total": "Total P&L",
            "realized": "Realized P&L",
            "unrealized": "Unrealized P&L",
        }[value],
    )

    winners = ranked(snapshot.traders, metric, True)
    losers = ranked(snapshot.traders, metric, False)

    def leader_metric(traders: tuple[Trader, ...], label: str, column: Any) -> None:
        if traders:
            leader = traders[0]
            name = leader.name or f"{leader.wallet[:8]}…{leader.wallet[-4:]}"
            column.metric(f"{label} · {name}", f"{getattr(leader, metric):+,.2f} USDC")
        else:
            column.metric(label, "—")

    left, right = st.columns(2)
    leader_metric(winners, "Top winner", left)
    leader_metric(losers, "Top loser", right)

    def leaderboard(traders: tuple[Trader, ...], winners: bool, tab: Any) -> None:
        with tab:
            if not traders:
                st.info("No positive P&L found." if winners else "No negative P&L found.")
                return

            def row(pair: tuple[int, Trader]) -> dict[str, Any]:
                index, trader = pair
                return {
                    "Rank": index,
                    "Trader": trader.name or f"{trader.wallet[:8]}…{trader.wallet[-4:]}",
                    "Total": float(trader.total),
                    "Realized": float(trader.realized),
                    "Unrealized": float(trader.unrealized),
                    "Wallet": f"https://polymarket.com/profile/{trader.wallet}",
                }

            st.dataframe(
                list(map(row, enumerate(traders, 1))),
                hide_index=True,
                width="stretch",
                column_config={
                    "Total": st.column_config.NumberColumn("Total (USDC)", format="%+.2f"),
                    "Realized": st.column_config.NumberColumn("Realized (USDC)", format="%+.2f"),
                    "Unrealized": st.column_config.NumberColumn(
                        "Unrealized (USDC)", format="%+.2f"
                    ),
                    "Wallet": st.column_config.LinkColumn(display_text="View wallet"),
                },
            )

    winner_tab, loser_tab = st.tabs(("Top 10 winners", "Top 10 losers"))
    leaderboard(winners, True, winner_tab)
    leaderboard(losers, False, loser_tab)
    with st.expander("How profit/loss is calculated"):
        st.write(
            "Realized = profit/loss already booked. Unrealized = value of remaining holdings "
            "minus their entry cost. Total = realized + unrealized. These are API-reported "
            "economics for the lifetime of each position, independent of replay dates."
        )
        st.write(
            "Wallets are ranked separately; multiple wallets may belong to one person. "
            "API indexing and live pagination can lag or change. All pages loaded means "
            "currently servable API positions; it does not guarantee complete on-chain accounting."
        )


def rankings_page(config: Config, manifests: tuple[dict[str, Any], ...]) -> None:
    st.header("Trader rankings")
    if config.auto_select:
        st.caption("Automatically selected · top 3 in Tech, Sports and Politics by 24-hour volume.")
        if st.sidebar.button("Refresh market selection"):
            automatic_markets.clear()
        markets = automatic_markets()
    else:
        entries = check_watchlist(config.markets) if config.markets else ()
        tuple(
            map(
                lambda entry: (
                    st.warning(f"Could not load watchlist entry: {entry.identifier}")
                    if entry.error
                    else None
                ),
                entries,
            )
        )
        markets = tuple(
            {market.market_id: market for entry in entries for market in entry.markets}.values()
        )
        markets = markets or saved_markets(manifests)
    if not markets:
        st.info("Choose automatic selection in Recorder setup, or configure market slugs.")
        return
    categories = tuple(dict.fromkeys(map(lambda item: item.category or "manual", markets)))
    category = st.sidebar.selectbox(
        "Category",
        ("all",) + categories,
        format_func=lambda value: "All categories" if value == "all" else value.title(),
    )
    visible = tuple(
        filter(lambda item: category == "all" or (item.category or "manual") == category, markets)
    )
    with st.expander(f"Selected markets ({len(visible)})"):
        market_table(visible)
    market = choose_market(visible, "rankings")
    st.subheader(market.question)
    st.caption(
        f"{market.category.title() or 'Selected market'} · "
        f"{'Closed' if market.closed else 'Open'} · one market, both outcomes"
    )
    if market.protocol == "synthetic":
        st.info(
            "This is synthetic order book data. "
            "Trader profit/loss is available only for real Polymarket markets."
        )
        return
    if st.button("Refresh trader rankings"):
        trader_snapshot.clear()
    try:
        draw_traders(trader_snapshot(market))
    except (httpx.HTTPError, ValueError, KeyError, TypeError, TimeoutError) as exc:
        detail = str(exc) if isinstance(exc, ValueError) else type(exc).__name__
        st.error(
            f"Could not load trader rankings: {detail}. Try refreshing. "
            "Saved order book replay remains available."
        )


def replay_page(config: Config, manifests: tuple[dict[str, Any], ...], path: Path) -> None:
    st.header("Order book replay")
    st.caption(
        "Choose a market to replay its saved order book history. "
        "New data appears after a batch is saved."
    )
    if st.sidebar.button("Refresh archives", width="stretch"):
        refresh_catalog(config)
        load_window.clear()
        manifests = catalog(config)
    sessions = recording_sessions(config)
    archived = saved_markets(manifests)
    known = tuple(
        {
            market.market_id: market
            for market in archived
            + tuple(market for session in sessions for market in session.markets)
        }.values()
    )
    try:
        if config.auto_select:
            configured = automatic_markets()
        else:
            entries = check_watchlist(config.markets) if config.markets else ()
            configured = tuple(market for entry in entries for market in entry.markets)
            if any(entry.error for entry in entries):
                st.warning(
                    "Some watchlist entries could not be loaded. Saved markets remain available."
                )
    except (httpx.HTTPError, ValueError, KeyError, TypeError, TimeoutError):
        configured = ()
        st.warning(
            "Could not refresh the watchlist. Showing markets from local recording metadata."
        )
    combined = tuple({market.market_id: market for market in known + configured}.values())
    real = tuple(filter(lambda market: market.protocol != "synthetic", combined))
    demos = tuple(filter(lambda market: market.protocol == "synthetic", known))
    show_demo = st.sidebar.checkbox(
        "Show synthetic demo",
        value=not real and not config.auto_select and not config.markets,
        key="show-synthetic-demo",
    )
    choices = real + (demos if show_demo else ())
    if not choices:
        st.info(
            "No markets available. Check Recorder setup or run `poly_orderbook demo` to try replay."
        )
        return

    def matching(market_id: str) -> tuple[dict[str, Any], ...]:
        return tuple(
            filter(
                lambda item: any(entry["market_id"] == market_id for entry in item["markets"]),
                manifests,
            )
        )

    def label(market: Market) -> str:
        if market.protocol == "synthetic":
            return "Synthetic demo"
        return "Saved recording" if matching(market.market_id) else "No saved recording yet"

    market = choose_market(choices, "replay", {item.market_id: label(item) for item in choices})
    st.subheader(market.question)
    if market.protocol == "synthetic":
        st.warning("Synthetic demo data · this recording is a generated example.")
    else:
        st.caption(f"Real Polymarket market · {market.slug}")
    relevant = matching(market.market_id)
    local_sessions = tuple(filter(lambda session: session.includes(market.market_id), sessions))
    live = any(session.receiving(time.time_ns()) for session in local_sessions)
    if not relevant:
        if live:
            st.info(
                "Recording · waiting for the first saved batch for this market. "
                f"The recorder saves batches about every {config.batch_seconds} seconds. "
                "Use Refresh archives when the next batch is ready."
            )
        elif local_sessions:
            st.info(
                "No saved recordings for this market yet. A local session exists but has no "
                "recent incoming frames. Check the recorder terminal, "
                "then use Refresh archives when a batch is ready."
            )
        else:
            st.info(
                "No saved recordings for this market yet. "
                "Selecting a market does not start its recorder."
            )
            st.code(
                shlex.join(
                    ("uv", "run", "poly_orderbook", "record", "--config", str(path.resolve()))
                ),
                language="bash",
            )
            st.caption(
                "Run the configured watchlist recorder in another terminal, "
                "then refresh archives after a batch is saved."
            )
        return
    if live:
        st.caption(
            "Recording is receiving data · replay shows the saved portion. "
            "Refresh archives to see newer batches."
        )
    recordings = tuple(
        sorted(
            set(map(lambda item: item["recording_id"], relevant)),
            key=lambda recording: max(
                item["end_ns"] for item in relevant if item["recording_id"] == recording
            ),
            reverse=True,
        )
    )

    def recording_label(recording: str) -> str:
        batches = tuple(filter(lambda item: item["recording_id"] == recording, relevant))
        first = utc(min(map(lambda item: item["start_ns"], batches)))
        last = utc(max(map(lambda item: item["end_ns"], batches)))
        label = "Synthetic demo" if market.protocol == "synthetic" else "Recorded"
        return (
            f"{label} · {first:%Y-%m-%d %H:%M:%S}–{last:%Y-%m-%d %H:%M:%S} UTC "
            f"· session {recordings.index(recording) + 1}"
        )

    recording = st.sidebar.selectbox("Recording session", recordings, format_func=recording_label)
    selected = tuple(filter(lambda item: item["recording_id"] == recording, relevant))
    metadata = next(
        filter(lambda item: item["market_id"] == market.market_id, selected[0]["markets"])
    )
    asset = st.sidebar.selectbox(
        "Outcome to replay",
        metadata["asset_ids"],
        format_func=lambda item: metadata["outcomes"][metadata["asset_ids"].index(item)],
    )
    first = min(map(lambda item: item["start_ns"], selected))
    last = max(map(lambda item: item["end_ns"], selected))
    identity = (recording, asset)
    if st.session_state.get("identity") != identity:
        st.session_state.identity = identity
        st.session_state.position = 0
        st.session_state.playing = False
    with st.sidebar.expander("Replay time window", expanded=True):
        start_text = st.text_input(
            "Window start (UTC)",
            format_timestamp(max(first, last - 300_000_000_000)),
            key=f"start-{recording}",
        )
        end_text = st.text_input("Window end (UTC)", format_timestamp(last), key=f"end-{recording}")
    start, end = timestamp(start_text), timestamp(end_text)
    if end < start or end - start > 3600_000_000_000:
        st.warning("Choose a window between zero and 60 minutes.")
        return
    if start < first or end > last:
        st.warning("Choose a window within the committed recording's start and end times.")
        return
    signature = tuple(map(lambda item: item["batch_id"], selected))
    points = load_window(config, recording, asset, start, end, signature)
    st.caption(
        f"Replaying {metadata['outcomes'][metadata['asset_ids'].index(asset)]} · "
        f"{recording_label(recording)}"
    )
    explorer(points)


def setup_page(config: Config, path: Path) -> None:
    st.header("Recorder setup")
    if config.auto_select:
        st.success("Automatic selection enabled: 3 Tech + 3 Sports + 3 Politics markets.")
        st.caption(
            "The recorder picks distinct tradable binary contracts by 24-hour volume at startup. "
            "It keeps them fixed until the next recording; closed contracts stop receiving data. "
            "The current top markets can change between sessions."
        )
        market_table(automatic_markets())
        st.code(
            shlex.join(("uv", "run", "poly_orderbook", "record", "--config", str(path.resolve()))),
            language="bash",
        )
        st.caption(
            "Run this command in another terminal to start recording. "
            "Manual market URLs are ignored while automatic selection is enabled."
        )
    else:
        st.info(
            "For automatic picks, set auto_select = true in config.toml. No market URLs needed."
        )
        configured_watchlist(config, path)


def main() -> None:
    st.set_page_config(page_title="poly_orderbook", layout="wide")
    st.sidebar.markdown("**poly_orderbook**")
    path = Path(os.environ.get("POLY_ORDERBOOK_CONFIG", "config.toml"))
    if not path.exists():
        st.info(
            "Copy config.example.toml to config.toml, "
            "then run `poly_orderbook demo` to explore synthetic data."
        )
        return
    try:
        config = load_config(path)
        pages = ("Trader rankings", "Order book replay", "Recorder setup")
        default = 0 if config.auto_select or config.markets else 1
        page = st.sidebar.radio("View", pages, index=default, key="view")
        manifests = (
            catalog(config)
            if page == "Order book replay" or (page == "Trader rankings" and not config.auto_select)
            else ()
        )
        if page == "Trader rankings":
            rankings_page(config, manifests)
        elif page == "Order book replay":
            replay_page(config, manifests, path)
        else:
            setup_page(config, path)
    except Exception as exc:
        st.error(
            f"Could not load this view ({type(exc).__name__}). Check config or try refreshing. "
            "Saved recordings can be opened from Order book replay."
        )


if __name__ == "__main__":
    main()
