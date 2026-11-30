"""Small command boundary: parse inputs, invoke effects, print machine-readable results."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import math
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import httpx

from poly_orderbook import journal
from poly_orderbook.archive import seal_pending
from poly_orderbook.collector import record
from poly_orderbook.config import load_config
from poly_orderbook.demo import create_demo
from poly_orderbook.domain import book_data, metrics
from poly_orderbook.markets import discover
from poly_orderbook.replay import catalog, export_range, replay_at
from poly_orderbook.s3 import refresh_catalog, storage_report, upload_pending
from poly_orderbook.timestamps import parse_timestamp


def timestamp(value: str) -> int:
    try:
        return parse_timestamp(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


def positive_seconds(value: str) -> float:
    result = float(value)
    if not math.isfinite(result) or result <= 0:
        raise argparse.ArgumentTypeError("duration must be positive and finite")
    return result


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(
        prog="poly_orderbook", description="Record first. Replay deterministically."
    )
    commands = result.add_subparsers(dest="command", required=True)
    markets = commands.add_parser(
        "markets", help="resolve a market or list markets within an event"
    )
    markets.add_argument("identifier")
    names = ("record", "sync", "replay", "export", "ui", "demo", "status", "list")
    definitions = dict(map(lambda name: (name, commands.add_parser(name)), names))
    tuple(
        map(
            lambda command: command.add_argument(
                "--config", type=Path, default=Path("config.toml")
            ),
            definitions.values(),
        )
    )
    definitions["record"].add_argument("--duration", type=positive_seconds, default=None)
    tuple(
        map(
            lambda name: definitions[name].add_argument("--asset", required=True),
            ("replay", "export"),
        )
    )
    tuple(map(lambda name: definitions[name].add_argument("--recording"), ("replay", "export")))
    definitions["replay"].add_argument("--at", type=timestamp, required=True)
    definitions["export"].add_argument("--start", type=timestamp, required=True)
    definitions["export"].add_argument("--end", type=timestamp, required=True)
    definitions["export"].add_argument("--output", type=Path, required=True)
    definitions["ui"].add_argument("--port", type=int, default=8501)
    return result


async def discover_data(identifier: str) -> list[dict[str, Any]]:
    async with httpx.AsyncClient(timeout=20) as client:
        return list(map(lambda market: market.data(), await discover(client, identifier)))


def execute(args: argparse.Namespace) -> Any:
    if args.command == "markets":
        return asyncio.run(discover_data(args.identifier))
    config = load_config(args.config)
    if args.command == "ui":
        environment = {**os.environ, "POLY_ORDERBOOK_CONFIG": str(args.config.resolve())}
        completed = subprocess.run(
            [
                sys.executable,
                "-m",
                "streamlit",
                "run",
                str(Path(__file__).with_name("ui.py")),
                "--server.address=127.0.0.1",
                f"--server.port={args.port}",
                "--browser.gatherUsageStats=false",
                "--server.headless=true",
            ],
            env=environment,
            check=False,
        )
        if completed.returncode:
            raise RuntimeError("explorer exited unsuccessfully")
        return None
    journal.initialize(config.journal)
    if args.command == "record":
        return {"recording_id": asyncio.run(record(config, args.duration))}
    if args.command == "demo":
        return {
            "recording_id": create_demo(config),
            "asset": "demo-yes",
            "start": "2026-01-01T00:00:00Z",
            "end": "2026-01-01T00:03:00Z",
        }
    if args.command == "sync":
        import time

        sealed = seal_pending(config, force=True, now_ns=time.time_ns())
        return {
            "sealed_batches": len(sealed),
            "uploaded_bytes": upload_pending(config),
            "new_catalog_entries": refresh_catalog(config),
        }
    if args.command == "status":
        return storage_report(config)
    if args.command == "list":
        return list(
            map(
                lambda item: {
                    key: item[key]
                    for key in ("recording_id", "start_ns", "end_ns", "markets", "assets")
                },
                catalog(config),
            )
        )
    if args.command == "replay":
        book = replay_at(config, args.asset, args.at, args.recording)
        return {"book": book_data(book), "metrics": metrics(book)}
    if args.command == "export":
        export_range(config, args.asset, args.start, args.end, args.output, args.recording)
        return {"output": str(args.output.resolve())}
    raise ValueError("unknown command")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    args = parser().parse_args()
    try:
        result = execute(args)
    except KeyboardInterrupt:
        print("Recording stopped; committed data remains available.", file=sys.stderr)
        raise SystemExit(130) from None
    except Exception as exc:
        # Payloads, credentials, and request headers must never appear in error output.
        if isinstance(exc, (ValueError, FileNotFoundError, RuntimeError)):
            message = str(exc)
        else:
            message = (
                f"{type(exc).__name__}: operation failed; check configuration and connectivity"
            )
        print(f"poly_orderbook: {message}", file=sys.stderr)
        raise SystemExit(1) from None
    if result is not None:
        print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
