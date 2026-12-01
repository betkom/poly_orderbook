"""Validate user input once, before opening sockets or starting uploads."""

from __future__ import annotations

import re
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dotenv import load_dotenv


@dataclass(frozen=True)
class Config:
    markets: tuple[str, ...] = ()
    data_dir: Path = Path("data")
    bucket: str = ""
    prefix: str = "poly_orderbook"
    region: str = "us-east-1"
    min_free_bytes: int = 2 * 1024**3
    batch_seconds: int = 300
    batch_bytes: int = 32 * 1024**2
    checkpoint_seconds: int = 60
    auto_select: bool = False

    @property
    def journal(self) -> Path:
        return self.data_dir / "journal.db"


def positive_int(data: dict[str, Any], key: str, default: int) -> int:
    value = data.get(key, default)
    if type(value) is not int or value <= 0:
        raise ValueError(f"{key} must be a positive integer")
    return value


def load_config(path: Path) -> Config:
    # Credentials are process configuration, never part of serialized market data.
    # Use the selected config directory, not a search through unrelated parent folders.
    load_dotenv(path.resolve().with_name(".env"), override=False, interpolate=False)
    with path.open("rb") as handle:
        data = tomllib.load(handle)
    allowed = {
        "markets",
        "auto_select",
        "data_dir",
        "bucket",
        "prefix",
        "region",
        "min_free_bytes",
        "batch_seconds",
        "batch_bytes",
        "checkpoint_seconds",
    }
    if data.keys() - allowed:
        raise ValueError(
            f"unknown configuration fields: {', '.join(sorted(data.keys() - allowed))}"
        )
    automatic = data.get("auto_select", False)
    if not isinstance(automatic, bool):
        raise ValueError("auto_select must be true or false")
    markets = data.get("markets", [])
    if not isinstance(markets, list) or any(
        not isinstance(item, str) or not item for item in markets
    ):
        raise ValueError("markets must be an array of nonempty URLs or slugs")
    if len(markets) > 10 or len(markets) != len(set(markets)):
        raise ValueError("watchlist must contain at most 10 unique markets")
    fields = ("bucket", "prefix", "region", "data_dir")
    if any(key in data and not isinstance(data[key], str) for key in fields):
        raise ValueError("bucket, prefix, region, and data_dir must be strings")
    bucket = data.get("bucket", "")
    if bucket and not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket):
        raise ValueError("bucket must be an S3 bucket name, without s3://")
    prefix = data.get("prefix", "poly_orderbook").strip("/")
    if not prefix or not re.fullmatch(r"[A-Za-z0-9_./=-]+", prefix) or ".." in prefix.split("/"):
        raise ValueError("prefix must be a safe, nonempty S3 key prefix")
    directory = Path(data.get("data_dir", "data")).expanduser()
    directory = directory if directory.is_absolute() else path.resolve().parent / directory
    defaults = Config()
    return Config(
        tuple(markets),
        directory.resolve(),
        bucket,
        prefix,
        data.get("region", "us-east-1"),
        positive_int(data, "min_free_bytes", defaults.min_free_bytes),
        positive_int(data, "batch_seconds", defaults.batch_seconds),
        positive_int(data, "batch_bytes", defaults.batch_bytes),
        positive_int(data, "checkpoint_seconds", defaults.checkpoint_seconds),
        automatic,
    )
