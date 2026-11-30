"""Durable append-only ingestion and a small transactional processing catalog."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict
from pathlib import Path
from typing import Any

from poly_orderbook.domain import Book, Frame, book_data, book_from_data, dumps

SCHEMA = """
CREATE TABLE IF NOT EXISTS recordings (
 id TEXT PRIMARY KEY, started_ns INTEGER NOT NULL, ended_ns INTEGER,
 markets_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS frames (
 idx INTEGER PRIMARY KEY AUTOINCREMENT, recording_id TEXT NOT NULL,
 connection_id TEXT NOT NULL, received_ns INTEGER NOT NULL,
 monotonic_ns INTEGER NOT NULL, payload TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS frames_recording ON frames(recording_id, idx);
CREATE TABLE IF NOT EXISTS progress (
 recording_id TEXT PRIMARY KEY, cursor INTEGER NOT NULL, books_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS batches (
 id TEXT PRIMARY KEY, recording_id TEXT NOT NULL, start_idx INTEGER NOT NULL,
 end_idx INTEGER NOT NULL, manifest_path TEXT NOT NULL, uploaded_ns INTEGER
);
CREATE TABLE IF NOT EXISTS metadata (
 recording_id TEXT NOT NULL, received_ns INTEGER NOT NULL, markets_json TEXT NOT NULL,
 PRIMARY KEY(recording_id, received_ns)
);
CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
"""


@contextmanager
def database(path: Path) -> Iterator[sqlite3.Connection]:
    connection = sqlite3.connect(path, timeout=30)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA synchronous=FULL")
    try:
        with connection:
            yield connection
    finally:
        connection.close()


def initialize(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with database(path) as connection:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.executescript(SCHEMA)


def start_recording(
    path: Path, recording_id: str, now_ns: int, markets: tuple[dict[str, Any], ...]
) -> None:
    with database(path) as connection:
        connection.execute(
            "INSERT INTO recordings VALUES (?, ?, NULL, ?)", (recording_id, now_ns, dumps(markets))
        )
        connection.execute(
            "INSERT INTO metadata VALUES (?, ?, ?)", (recording_id, now_ns, dumps(markets))
        )


def save_metadata(
    path: Path, recording_id: str, now_ns: int, markets: tuple[dict[str, Any], ...]
) -> None:
    with database(path) as connection:
        connection.execute(
            "INSERT OR REPLACE INTO metadata VALUES (?, ?, ?)",
            (recording_id, now_ns, dumps(markets)),
        )


def finish_recording(path: Path, recording_id: str, now_ns: int) -> None:
    with database(path) as connection:
        connection.execute("UPDATE recordings SET ended_ns=? WHERE id=?", (now_ns, recording_id))


def append_frame(
    path: Path,
    recording_id: str,
    connection_id: str,
    received_ns: int,
    monotonic_ns: int,
    payload: str,
) -> Frame:
    with database(path) as connection:
        cursor = connection.execute(
            "INSERT INTO frames(recording_id,connection_id,received_ns,monotonic_ns,payload) "
            "VALUES (?,?,?,?,?)",
            (recording_id, connection_id, received_ns, monotonic_ns, payload),
        )
        assert cursor.lastrowid is not None
        return Frame(
            cursor.lastrowid, recording_id, connection_id, received_ns, monotonic_ns, payload
        )


def read_frames(
    path: Path, recording_id: str, after: int = 0, limit: int = 20_000
) -> tuple[Frame, ...]:
    with database(path) as connection:
        rows = connection.execute(
            "SELECT idx,recording_id,connection_id,received_ns,monotonic_ns,payload "
            "FROM frames WHERE recording_id=? AND idx>? ORDER BY idx LIMIT ?",
            (recording_id, after, limit),
        ).fetchall()
    return tuple(map(lambda row: Frame(*tuple(row)), rows))


def recordings(path: Path) -> tuple[dict[str, Any], ...]:
    with database(path) as connection:
        rows = connection.execute("SELECT * FROM recordings ORDER BY started_ns").fetchall()
    return tuple(map(dict, rows))


def recording_metadata(
    path: Path, recording_id: str, start_ns: int = 0, end_ns: int = 2**63 - 1
) -> tuple[dict[str, Any], ...]:
    with database(path) as connection:
        rows = connection.execute(
            "SELECT * FROM metadata WHERE recording_id=? AND received_ns<=? AND "
            "(received_ns>=? OR received_ns=(SELECT MAX(received_ns) FROM metadata "
            "WHERE recording_id=? AND received_ns<=?)) ORDER BY received_ns",
            (recording_id, end_ns, start_ns, recording_id, start_ns),
        ).fetchall()
    return tuple(map(dict, rows))


def bind_destination(path: Path, bucket: str, prefix: str) -> None:
    if not bucket:
        return
    target = dumps({"bucket": bucket, "prefix": prefix})
    with database(path) as connection:
        connection.execute("INSERT OR IGNORE INTO settings VALUES ('s3_destination', ?)", (target,))
        row = connection.execute("SELECT value FROM settings WHERE key='s3_destination'").fetchone()
        if row["value"] != target:
            raise ValueError(
                "archive destination changed; use a new data_dir for another bucket/prefix"
            )


def load_progress(path: Path, recording_id: str) -> tuple[int, dict[str, Book]]:
    with database(path) as connection:
        row = connection.execute(
            "SELECT cursor,books_json FROM progress WHERE recording_id=?", (recording_id,)
        ).fetchone()
    if row is None:
        return 0, {}
    books = json.loads(row["books_json"])
    return row["cursor"], dict(map(lambda item: (item[0], book_from_data(item[1])), books.items()))


def commit_batch(
    path: Path,
    batch_id: str,
    recording_id: str,
    start: int,
    end: int,
    manifest: Path,
    books: dict[str, Book],
) -> None:
    encoded = dumps(dict(map(lambda item: (item[0], book_data(item[1])), books.items())))
    with database(path) as connection:
        connection.execute(
            "INSERT INTO batches VALUES (?,?,?,?,?,NULL)",
            (batch_id, recording_id, start, end, str(manifest)),
        )
        connection.execute(
            "INSERT OR REPLACE INTO progress VALUES (?,?,?)", (recording_id, end, encoded)
        )


def pending_batches(path: Path) -> tuple[dict[str, Any], ...]:
    with database(path) as connection:
        rows = connection.execute(
            "SELECT * FROM batches WHERE uploaded_ns IS NULL ORDER BY end_idx"
        )
        return tuple(map(dict, rows.fetchall()))


def mark_uploaded(path: Path, batch_id: str, now_ns: int) -> None:
    with database(path) as connection:
        connection.execute("UPDATE batches SET uploaded_ns=? WHERE id=?", (now_ns, batch_id))


def journal_stats(path: Path) -> dict[str, Any]:
    with database(path) as connection:
        frames = connection.execute("SELECT COUNT(*),COALESCE(SUM(LENGTH(payload)),0) FROM frames")
        count, size = frames.fetchone()
        pending = connection.execute("SELECT COUNT(*) FROM batches WHERE uploaded_ns IS NULL")
        return {
            "journal_frames": count,
            "journal_payload_bytes": size,
            "pending_batches": pending.fetchone()[0],
        }


def prune_uploaded(path: Path, before_ns: int) -> None:
    with database(path) as connection:
        connection.execute(
            "DELETE FROM frames WHERE received_ns<? AND EXISTS (SELECT 1 FROM batches b "
            "WHERE b.recording_id=frames.recording_id AND frames.idx BETWEEN b.start_idx "
            "AND b.end_idx AND b.uploaded_ns IS NOT NULL)",
            (before_ns,),
        )
        # Reuse free pages; VACUUM would require a second copy of the entire journal.
        connection.execute("PRAGMA incremental_vacuum")


def frame_row(frame: Frame) -> dict[str, Any]:
    return asdict(frame)


def recover_interrupted(path: Path, now_ns: int, monotonic_ns: int) -> None:
    """An unclosed recording cannot be treated as continuously observed after a crash."""
    interrupted = tuple(filter(lambda row: row["ended_ns"] is None, recordings(path)))

    def recover(row: dict[str, Any]) -> None:
        with database(path) as connection:
            last = connection.execute(
                "SELECT received_ns FROM frames WHERE recording_id=? ORDER BY idx DESC LIMIT 1",
                (row["id"],),
            ).fetchone()
        start = last["received_ns"] if last else row["started_ns"]
        append_frame(
            path,
            row["id"],
            "recovery",
            now_ns,
            monotonic_ns,
            dumps({"__control__": "gap", "reason": "interrupted recording", "gap_start_ns": start}),
        )
        finish_recording(path, row["id"], now_ns)

    tuple(map(recover, interrupted))
