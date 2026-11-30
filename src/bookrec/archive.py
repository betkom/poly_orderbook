"""Immutable Parquet batches. A manifest is the commit marker for a complete batch."""

from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from decimal import Decimal
from functools import reduce
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from bookrec import journal
from bookrec.config import Config
from bookrec.domain import Book, Event, Frame, apply_events, book_data, dumps, safe_normalize

SCHEMA_VERSION = 1
FRAME_SCHEMA = pa.schema(
    [
        ("index", pa.int64()),
        ("recording_id", pa.string()),
        ("connection_id", pa.string()),
        ("received_ns", pa.int64()),
        ("monotonic_ns", pa.int64()),
        ("payload", pa.string()),
    ]
)
EVENT_SCHEMA = pa.schema(
    [
        ("frame_index", pa.int64()),
        ("event_index", pa.int64()),
        ("recording_id", pa.string()),
        ("connection_id", pa.string()),
        ("received_ns", pa.int64()),
        ("monotonic_ns", pa.int64()),
        ("source_ts_ms", pa.int64()),
        ("asset_id", pa.string()),
        ("kind", pa.string()),
        ("payload", pa.string()),
        ("price", pa.decimal128(38, 18)),
        ("size", pa.decimal128(38, 18)),
    ]
)
CHECKPOINT_SCHEMA = pa.schema(
    [
        ("recording_id", pa.string()),
        ("frame_index", pa.int64()),
        ("received_ns", pa.int64()),
        ("books_json", pa.string()),
    ]
)


@contextmanager
def exclusive_lock(path: Path) -> Iterator[None]:
    """One recorder and one batch writer; OS releases locks even after a hard crash."""
    import fcntl

    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError(f"another process owns {path.name}") from exc
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def atomic_write(path: Path, payload: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".partial")
    with temporary.open("wb") as handle:
        handle.write(payload)
        handle.flush()
        os.fsync(handle.fileno())
    temporary.replace(path)


def checksum(path: Path) -> str:
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def event_row(event: Event) -> dict[str, Any]:
    payload = json.loads(event.payload)
    numeric = event.kind in ("change", "trade")
    return {
        **asdict(event),
        "price": Decimal(payload["price"]) if numeric else None,
        "size": Decimal(payload["size"]) if numeric and "size" in payload else None,
    }


@dataclass(frozen=True)
class Derived:
    books: dict[str, Book]
    checkpoints: tuple[dict[str, Any], ...] = ()
    last_checkpoint_ns: int = -1


def checkpoint(frame: Frame, books: dict[str, Book]) -> dict[str, Any]:
    return {
        "recording_id": frame.recording_id,
        "frame_index": frame.index,
        "received_ns": frame.received_ns,
        "books_json": dumps(dict(map(lambda pair: (pair[0], book_data(pair[1])), books.items()))),
    }


def derive(
    frames: tuple[Frame, ...], books: dict[str, Book], interval_ns: int
) -> tuple[Derived, tuple[Event, ...]]:
    groups = tuple(map(safe_normalize, frames))

    def advance(state: Derived, pair: tuple[Frame, tuple[Event, ...]]) -> Derived:
        frame, events = pair
        updated = apply_events(state.books, events)
        due = (
            state.last_checkpoint_ns < 0
            or frame.monotonic_ns - state.last_checkpoint_ns >= interval_ns
        )
        return Derived(
            updated,
            state.checkpoints + ((checkpoint(frame, updated),) if due else ()),
            frame.monotonic_ns if due else state.last_checkpoint_ns,
        )

    derived = reduce(advance, zip(frames, groups, strict=True), Derived(books))
    final = checkpoint(frames[-1], derived.books)
    checkpoints = derived.checkpoints
    if not checkpoints or checkpoints[-1]["frame_index"] != frames[-1].index:
        checkpoints = checkpoints + (final,)
    return Derived(derived.books, checkpoints, derived.last_checkpoint_ns), tuple(
        event for group in groups for event in group
    )


def write_parquet(
    root: Path, relative: str, rows: tuple[dict[str, Any], ...], schema: Any
) -> dict[str, Any]:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".partial")
    pq.write_table(pa.Table.from_pylist(list(rows), schema=schema), temporary, compression="zstd")
    with temporary.open("rb") as handle:
        os.fsync(handle.fileno())
    temporary.replace(path)
    return {
        "path": relative,
        "sha256": checksum(path),
        "bytes": path.stat().st_size,
        "rows": len(rows),
    }


def seal_one(config: Config, recording: dict[str, Any], *, force: bool, now_ns: int) -> Path | None:
    recording_id = recording["id"]
    cursor, previous = journal.load_progress(config.journal, recording_id)
    frames = journal.read_frames(config.journal, recording_id, cursor)
    if not frames:
        return None
    payload_size = sum(map(lambda frame: len(frame.payload.encode()), frames))
    if (
        not force
        and payload_size < config.batch_bytes
        and (now_ns - frames[0].received_ns < config.batch_seconds * 1_000_000_000)
        and len(frames) < 20_000
    ):
        return None
    # Bound batches at a frame boundary without splitting an atomic source message.
    sizes = tuple(map(lambda frame: len(frame.payload.encode()), frames))
    from itertools import accumulate, takewhile

    count = max(
        1, len(tuple(takewhile(lambda total: total <= config.batch_bytes, accumulate(sizes))))
    )
    frames = frames[:count]
    assets = tuple(
        asset for market in json.loads(recording["markets_json"]) for asset in market["asset_ids"]
    )
    seed = previous or dict(map(lambda asset: (asset, Book(asset)), assets))
    derived, events = derive(frames, seed, config.checkpoint_seconds * 1_000_000_000)
    batch_id = f"{recording_id}-{frames[0].index}-{frames[-1].index}"
    moment = datetime.fromtimestamp(frames[0].received_ns / 1e9, UTC)
    partition = f"date={moment:%Y-%m-%d}/hour={moment:%H}/recording={recording_id}/{batch_id}"
    root = config.data_dir / "archive"
    definitions = (
        ("raw", tuple(map(asdict, frames)), FRAME_SCHEMA),
        ("events", tuple(map(event_row, events)), EVENT_SCHEMA),
        ("checkpoints", derived.checkpoints, CHECKPOINT_SCHEMA),
    )
    files = dict(
        map(
            lambda item: (
                item[0],
                write_parquet(root, f"{item[0]}/{partition}.parquet", item[1], item[2]),
            ),
            definitions,
        )
    )
    manifest = {
        "schema_version": SCHEMA_VERSION,
        "batch_id": batch_id,
        "recording_id": recording_id,
        "start_frame": frames[0].index,
        "end_frame": frames[-1].index,
        "start_ns": min(map(lambda frame: frame.received_ns, frames)),
        "end_ns": max(map(lambda frame: frame.received_ns, frames)),
        "assets": assets,
        "markets": json.loads(recording["markets_json"]),
        "metadata_history": journal.recording_metadata(config.journal, recording_id),
        "files": files,
    }
    path = root / f"manifests/{partition}.json"
    atomic_write(path, dumps(manifest).encode())
    journal.commit_batch(
        config.journal,
        batch_id,
        recording_id,
        frames[0].index,
        frames[-1].index,
        path,
        derived.books,
    )
    return path


def seal_pending(config: Config, *, force: bool, now_ns: int) -> tuple[Path, ...]:
    def seal_recording(recording: dict[str, Any]) -> tuple[Path, ...]:
        # This loop is an effect boundary: drain bounded chunks without recursive stack growth.
        sealed: list[Path] = []
        while path := seal_one(config, recording, force=force, now_ns=now_ns):
            sealed.append(path)
        return tuple(sealed)

    with exclusive_lock(config.data_dir / "archive.lock"):
        return tuple(
            path
            for group in map(seal_recording, journal.recordings(config.journal))
            for path in group
        )


def safe_path(root: Path, relative: str) -> Path:
    path = root / relative
    if path.is_absolute() and Path(relative).is_absolute():
        raise ValueError("archive paths must be relative")
    if not path.resolve().is_relative_to(root.resolve()):
        raise ValueError("archive path escapes storage directory")
    return path


def read_manifest(path: Path) -> dict[str, Any]:
    data: dict[str, Any] = json.loads(path.read_text())
    if data.get("schema_version") != SCHEMA_VERSION:
        raise ValueError("unsupported archive schema version")
    if not re_identifier(data.get("recording_id")):
        raise ValueError("invalid recording identifier in manifest")
    if set(data.get("files", {})) != {"raw", "events", "checkpoints"}:
        raise ValueError("manifest must contain all three datasets")
    return data


def re_identifier(value: Any) -> bool:
    import re

    return isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_-]+", value) is not None


def local_manifests(config: Config) -> tuple[dict[str, Any], ...]:
    paths = (config.data_dir / "archive/manifests").rglob("*.json")

    def read(path: Path) -> dict[str, Any]:
        data = read_manifest(path)
        return {**data, "manifest_path": str(path)}

    return tuple(
        sorted(map(read, paths), key=lambda item: (item["recording_id"], item["start_frame"]))
    )
