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

import plotly.graph_objects as go
import streamlit as st

from poly_orderbook.config import Config, load_config
from poly_orderbook.domain import Book, metrics
from poly_orderbook.markets import Market, WatchlistEntry, inspect_watchlist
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
            "These entries configure the recorder. The replay market selector below "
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


def main() -> None:
    st.set_page_config(page_title="poly_orderbook · Replay", layout="wide")
    st.title("poly_orderbook")
    st.caption("ORDER BOOK RECORDER / REPLAY WORKBENCH")
    path = Path(os.environ.get("POLY_ORDERBOOK_CONFIG", "config.toml"))
    if not path.exists():
        st.info(
            "Copy config.example.toml to config.toml, then run `poly_orderbook demo` "
            "to explore synthetic data."
        )
        return
    try:
        config = load_config(path)
        configured_watchlist(config, path)
        if st.sidebar.button("Refresh archives", width="stretch"):
            refresh_catalog(config)
            st.cache_data.clear()
        manifests = catalog(config)
        if not manifests:
            st.info(
                "No committed batches yet. Run `poly_orderbook demo` "
                "or start `poly_orderbook record`."
            )
            return
        st.caption("Replay saved recordings")
        recordings = tuple(dict.fromkeys(map(lambda item: item["recording_id"], manifests)))
        recording = st.sidebar.selectbox("Recording", recordings)
        selected = tuple(filter(lambda item: item["recording_id"] == recording, manifests))
        markets = selected[0]["markets"]
        market = st.sidebar.selectbox(
            "Recorded market", markets, format_func=lambda item: item["question"]
        )
        asset = st.sidebar.selectbox(
            "Outcome",
            market["asset_ids"],
            format_func=lambda item: market["outcomes"][market["asset_ids"].index(item)],
        )
        first = min(map(lambda item: item["start_ns"], selected))
        last = max(map(lambda item: item["end_ns"], selected))
        identity = (recording, asset)
        if st.session_state.get("identity") != identity:
            st.session_state.identity = identity
            st.session_state.position = 0
            st.session_state.playing = False
        start_text = st.sidebar.text_input(
            "Window start (UTC)",
            format_timestamp(max(first, last - 300_000_000_000)),
            key=f"start-{recording}",
        )
        end_text = st.sidebar.text_input(
            "Window end (UTC)", format_timestamp(last), key=f"end-{recording}"
        )
        start, end = timestamp(start_text), timestamp(end_text)
        if end < start or end - start > 3600_000_000_000:
            st.warning("Choose a window between zero and 60 minutes.")
            return
        if start < first or end > last:
            st.warning("Choose a window within the committed recording's start and end times.")
            return
        signature = tuple(map(lambda item: item["batch_id"], selected))
        points = load_window(config, recording, asset, start, end, signature)
        st.subheader(market["question"])
        st.sidebar.caption(
            "Archives appear after batches seal, at most every five minutes while collecting."
        )
        explorer(points)
    except Exception as exc:
        st.error(
            f"Could not load recording ({type(exc).__name__}). "
            "Check config or run `poly_orderbook sync`."
        )


if __name__ == "__main__":
    main()
