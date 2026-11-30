"""Selective archive reads and deterministic replay using the recording reducer."""

from __future__ import annotations

import json
from dataclasses import dataclass, replace
from functools import reduce
from itertools import accumulate, groupby, islice
from pathlib import Path
from typing import Any

import duckdb

from poly_orderbook.archive import EVENT_SCHEMA, atomic_write, local_manifests, read_manifest
from poly_orderbook.config import Config
from poly_orderbook.domain import Book, Event, apply_events, book_from_data, dumps, metrics
from poly_orderbook.s3 import cached_dataset


def catalog(config: Config) -> tuple[dict[str, Any], ...]:
    remote = tuple(map(read_manifest, (config.data_dir / "catalog/manifests").rglob("*.json")))
    unique = dict(map(lambda item: (item["batch_id"], item), remote + local_manifests(config)))
    return tuple(
        sorted(unique.values(), key=lambda item: (item["recording_id"], item["start_frame"]))
    )


def select_recording(
    config: Config, asset: str, recording_id: str | None
) -> tuple[dict[str, Any], ...]:
    matches = tuple(
        filter(
            lambda item: (
                asset in item["assets"]
                and (recording_id is None or item["recording_id"] == recording_id)
            ),
            catalog(config),
        )
    )
    ids = {item["recording_id"] for item in matches}
    if not matches:
        raise ValueError("no committed recording for this asset; run demo, record, or sync first")
    if len(ids) != 1:
        raise ValueError("asset appears in multiple recordings; specify --recording")
    return matches


def query_rows(
    config: Config,
    manifests: tuple[dict[str, Any], ...],
    dataset: str,
    clause: str = "",
    parameters: tuple[Any, ...] = (),
) -> tuple[dict[str, Any], ...]:
    if not manifests:
        return ()
    paths = list(map(lambda manifest: str(cached_dataset(config, manifest, dataset)), manifests))
    # Dataset names/SQL are internal constants. All user values are bound parameters.
    with duckdb.connect() as connection:
        cursor = connection.execute(
            f"SELECT * FROM read_parquet(?, hive_partitioning=false) {clause}", [paths, *parameters]
        )
        columns = tuple(map(lambda column: column[0], cursor.description))
        return tuple(map(lambda row: dict(zip(columns, row, strict=True)), cursor.fetchall()))


def read_events(
    config: Config,
    manifests: tuple[dict[str, Any], ...],
    asset: str,
    *,
    after_frame: int = 0,
    until_ns: int | None = None,
) -> tuple[Event, ...]:
    rows = query_rows(
        config,
        manifests,
        "events",
        "WHERE asset_id IN (?, '*') AND frame_index>? AND received_ns<=? "
        "ORDER BY frame_index,event_index",
        (asset, after_frame, until_ns if until_ns is not None else 2**63 - 1),
    )
    fields = tuple(Event.__dataclass_fields__)
    return tuple(map(lambda row: Event(**{key: row[key] for key in fields}), rows))


@dataclass(frozen=True)
class Coverage:
    start_ns: int
    end_ns: int
    available: bool
    reason: str


def coverage(
    events: tuple[Event, ...],
    asset: str,
    start_ns: int,
    end_ns: int,
    seed: Book | None = None,
) -> tuple[Coverage, ...]:
    """Infer intervals from atomic frame groups, never from price interpolation."""
    groups = tuple(
        tuple(group) for _, group in groupby(events, key=lambda event: event.frame_index)
    )

    def transition(
        state: tuple[Book, tuple[Coverage, ...], int], group: tuple[Event, ...]
    ) -> tuple[Book, tuple[Coverage, ...], int]:
        book, intervals, beginning = state
        updated = apply_events({asset: book}, group)[asset]
        if updated.available == book.available and updated.reason == book.reason:
            return updated, intervals, beginning
        change_ns = group[-1].received_ns
        if group[-1].kind == "gap":
            change_ns = max(
                beginning, int(json.loads(group[-1].payload).get("gap_start_ns", change_ns))
            )
        interval = Coverage(beginning, change_ns, book.available, book.reason)
        return updated, intervals + ((interval,) if change_ns > beginning else ()), change_ns

    initial: tuple[Book, tuple[Coverage, ...], int] = (seed or Book(asset), (), start_ns)
    final, intervals, beginning = reduce(transition, groups, initial)
    return intervals + (
        (Coverage(beginning, end_ns, final.available, final.reason),) if end_ns >= beginning else ()
    )


def replay_at(config: Config, asset: str, at_ns: int, recording_id: str | None = None) -> Book:
    manifests = select_recording(config, asset, recording_id)
    end_ns = max(map(lambda item: item["end_ns"], manifests))
    if at_ns > end_ns:
        return Book(asset, reason="outside committed recording coverage")
    # Only the latest eligible batch and batches overlapping the seek time need downloading.
    eligible = tuple(filter(lambda item: item["start_ns"] <= at_ns, manifests))
    if not eligible:
        return Book(asset)
    latest = eligible[-1]
    checkpoints = query_rows(
        config,
        (latest,),
        "checkpoints",
        "WHERE received_ns<=? ORDER BY frame_index DESC LIMIT 1",
        (at_ns,),
    )
    previous = tuple(filter(lambda item: item["end_frame"] < latest["start_frame"], manifests))
    if not checkpoints and previous:
        checkpoints = query_rows(
            config, (previous[-1],), "checkpoints", "ORDER BY frame_index DESC LIMIT 1"
        )
    row = checkpoints[0] if checkpoints else None
    cursor = int(row["frame_index"]) if row else 0
    seed = book_from_data(json.loads(row["books_json"])[asset]) if row else Book(asset)
    needed = tuple(
        filter(lambda item: item["end_frame"] > cursor and item["start_ns"] <= at_ns, manifests)
    )
    events = read_events(config, needed, asset, after_frame=cursor, until_ns=at_ns)
    result = apply_events({asset: seed}, events)[asset]
    # Check the next batch too: its disconnect marker can conservatively start a gap
    # at the last received frame in the previous batch.
    lookahead = tuple(filter(lambda item: item["start_frame"] > latest["end_frame"], manifests))[:1]
    boundary_events = read_events(config, (latest,) + lookahead, asset)
    retroactive = tuple(
        filter(
            lambda event: (
                event.kind == "gap"
                and event.received_ns > at_ns
                and int(json.loads(event.payload).get("gap_start_ns", event.received_ns)) <= at_ns
            ),
            boundary_events,
        )
    )
    if retroactive and not result.resolved:
        return replace(result, available=False, reason="connection coverage gap")
    return result


@dataclass(frozen=True)
class Point:
    frame_index: int
    received_ns: int
    monotonic_ns: int
    connection_id: str
    book: Book
    trade: str | None = None


def timeline(events: tuple[Event, ...], asset: str, seed: Book | None = None) -> tuple[Point, ...]:
    grouped = tuple(
        tuple(group) for _, group in groupby(events, key=lambda event: event.frame_index)
    )

    states = accumulate(
        grouped,
        lambda previous, group: apply_events({asset: previous}, group)[asset],
        initial=seed or Book(asset),
    )

    def point(pair: tuple[tuple[Event, ...], Book]) -> Point:
        group, book = pair
        trade = next(
            map(
                lambda event: json.loads(event.payload)["price"],
                filter(
                    lambda event: event.kind == "trade" and event.asset_id == asset, reversed(group)
                ),
            ),
            None,
        )
        event = group[-1]
        return Point(
            event.frame_index,
            event.received_ns,
            event.monotonic_ns,
            event.connection_id,
            book,
            trade,
        )

    return tuple(map(point, zip(grouped, islice(states, 1, None), strict=True)))


def playback_delays(points: tuple[Point, ...], speed: int = 1) -> tuple[float, ...]:
    if speed not in (1, 5, 20):
        raise ValueError("speed must be 1, 5, or 20")

    def delay(pair: tuple[Point, Point]) -> float:
        previous, current = pair
        ns = (
            current.monotonic_ns - previous.monotonic_ns
            if (current.connection_id == previous.connection_id)
            else current.received_ns - previous.received_ns
        )
        return max(0.0, ns / 1e9 / speed)

    return (0.0,) + tuple(map(delay, zip(points, points[1:], strict=False))) if points else ()


def metric_rows(points: tuple[Point, ...]) -> tuple[dict[str, Any], ...]:
    return tuple(
        map(
            lambda point: {
                "received_ns": point.received_ns,
                "trade": point.trade,
                **metrics(point.book),
            },
            points,
        )
    )


def export_range(
    config: Config,
    asset: str,
    start_ns: int,
    end_ns: int,
    output: Path,
    recording_id: str | None = None,
) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    from poly_orderbook.archive import event_row

    if end_ns < start_ns:
        raise ValueError("end must be at or after start")
    manifests = select_recording(config, asset, recording_id)
    relevant = tuple(filter(lambda item: item["start_ns"] <= end_ns, manifests))
    following = tuple(filter(lambda item: item["start_ns"] > end_ns, manifests))[:1]
    if start_ns < min(item["start_ns"] for item in manifests) or end_ns > max(
        item["end_ns"] for item in manifests
    ):
        raise ValueError("export range must be within committed recording coverage")
    events = read_events(config, relevant + following, asset)
    selected = tuple(filter(lambda event: start_ns <= event.received_ns <= end_ns, events))
    output.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.Table.from_pylist(list(map(event_row, selected)), schema=EVENT_SCHEMA),
        output / "events.parquet",
        compression="zstd",
    )
    observed_end = max(map(lambda event: event.received_ns, events), default=end_ns)
    intervals = coverage(
        events, asset, min(item["start_ns"] for item in manifests), max(end_ns, observed_end)
    )
    clipped = tuple(
        map(
            lambda item: {
                "start_ns": max(start_ns, item.start_ns),
                "end_ns": min(end_ns, item.end_ns),
                "available": item.available,
                "reason": item.reason,
            },
            filter(lambda item: item.end_ns >= start_ns and item.start_ns <= end_ns, intervals),
        )
    )
    pq.write_table(
        pa.Table.from_pylist(
            list(clipped),
            schema=pa.schema(
                [
                    ("start_ns", pa.int64()),
                    ("end_ns", pa.int64()),
                    ("available", pa.bool_()),
                    ("reason", pa.string()),
                ]
            ),
        ),
        output / "coverage.parquet",
        compression="zstd",
    )
    from poly_orderbook.domain import book_data

    atomic_write(
        output / "initial_book.json",
        dumps(book_data(replay_at(config, asset, start_ns, recording_id))).encode(),
    )
