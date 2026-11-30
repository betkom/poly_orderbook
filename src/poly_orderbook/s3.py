"""AWS effects: retryable writes and checksum-verified, selective local downloads."""

from __future__ import annotations

import json
import time
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import boto3
from botocore.config import Config as AWSConfig

from poly_orderbook import journal
from poly_orderbook.archive import (
    atomic_write,
    checksum,
    read_manifest,
    safe_path,
    validate_manifest,
)
from poly_orderbook.config import Config

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client


def client_for(config: Config) -> S3Client:
    return boto3.client(
        "s3",
        region_name=config.region,
        config=AWSConfig(
            connect_timeout=10,
            read_timeout=30,
            retries={"max_attempts": 3, "mode": "standard"},
        ),
    )


def upload_batch(config: Config, client: S3Client, path: Path) -> int:
    journal.bind_destination(config.journal, config.bucket, config.prefix)
    manifest = read_manifest(path)
    root = config.data_dir / "archive"

    def upload(info: dict[str, Any]) -> int:
        local = safe_path(root, info["path"])
        if checksum(local) != info["sha256"]:
            raise ValueError("local archive checksum mismatch")
        key = f"{config.prefix}/{info['path']}"
        client.upload_file(
            str(local),
            config.bucket,
            key,
            ExtraArgs={
                "Metadata": {"sha256": info["sha256"]},
                "ServerSideEncryption": "AES256",
            },
        )
        head = client.head_object(Bucket=config.bucket, Key=key)
        if head.get("ContentLength") != info["bytes"] or (
            head.get("Metadata", {}).get("sha256") != info["sha256"]
        ):
            raise ValueError("S3 archive verification failed")
        return int(info["bytes"])

    total = sum(map(upload, manifest["files"].values()))
    key = f"{config.prefix}/{path.relative_to(root).as_posix()}"
    client.put_object(
        Bucket=config.bucket,
        Key=key,
        Body=path.read_bytes(),
        ContentType="application/json",
        ServerSideEncryption="AES256",
    )
    journal.mark_uploaded(config.journal, manifest["batch_id"], time.time_ns())
    return total


def upload_pending(config: Config, client: S3Client | None = None) -> int:
    if not config.bucket:
        return 0
    journal.bind_destination(config.journal, config.bucket, config.prefix)
    batches = journal.pending_batches(config.journal)
    if not batches:
        return 0
    client = client or client_for(config)
    return sum(
        map(
            lambda batch: upload_batch(config, client, Path(batch["manifest_path"])),
            batches,
        )
    )


def refresh_catalog(config: Config, client: S3Client | None = None) -> int:
    if not config.bucket:
        return 0
    journal.initialize(config.journal)
    journal.bind_destination(config.journal, config.bucket, config.prefix)
    client = client or client_for(config)
    prefix = f"{config.prefix}/manifests/"

    def download(item: Mapping[str, Any]) -> int:
        key = item["Key"]
        relative = key.removeprefix(config.prefix + "/")
        local = safe_path(config.data_dir / "catalog", relative)
        if local.exists():
            return 0
        response = client.get_object(Bucket=config.bucket, Key=key)
        body = response["Body"].read()
        # Validate before publishing to the local catalog.
        validate_manifest(json.loads(body))
        atomic_write(local, body)
        read_manifest(local)
        return 1

    pages = client.get_paginator("list_objects_v2").paginate(Bucket=config.bucket, Prefix=prefix)
    return sum(
        map(
            download,
            (
                item
                for page in pages
                for item in page.get("Contents", [])
                if item["Key"].endswith(".json")
            ),
        )
    )


def cached_dataset(
    config: Config, manifest: dict[str, Any], dataset: str, client: S3Client | None = None
) -> Path:
    info = manifest["files"][dataset]
    local = safe_path(config.data_dir / "archive", info["path"])
    if local.exists():
        if checksum(local) != info["sha256"]:
            raise ValueError(f"archive checksum mismatch: {local.name}")
        return local
    cached = safe_path(config.data_dir / "cache", info["path"])
    if cached.exists() and checksum(cached) == info["sha256"]:
        cached.touch()
        return cached
    if not config.bucket:
        raise ValueError("archive file unavailable locally; configure S3 to restore it")
    client = client or client_for(config)
    cached.parent.mkdir(parents=True, exist_ok=True)
    temporary = cached.with_suffix(f".{uuid4().hex}.download")
    client.download_file(config.bucket, f"{config.prefix}/{info['path']}", str(temporary))
    if checksum(temporary) != info["sha256"]:
        temporary.unlink(missing_ok=True)
        raise ValueError("download checksum mismatch")
    temporary.replace(cached)
    return cached


def storage_report(config: Config) -> dict[str, Any]:
    with journal.database(config.journal) as connection:
        batches = tuple(map(dict, connection.execute("SELECT * FROM batches").fetchall()))
    manifests = tuple(map(lambda row: (row, read_manifest(Path(row["manifest_path"]))), batches))

    def size(pair: tuple[dict[str, Any], dict[str, Any]]) -> int:
        return sum(map(lambda info: int(info["bytes"]), pair[1]["files"].values()))

    start = min(map(lambda pair: int(pair[1]["start_ns"]), manifests), default=time.time_ns())
    end = max(map(lambda pair: int(pair[1]["end_ns"]), manifests), default=start)
    total = sum(map(size, manifests))
    uploaded = tuple(filter(lambda pair: pair[0]["uploaded_ns"] is not None, manifests))
    pending = tuple(filter(lambda pair: pair[0]["uploaded_ns"] is None, manifests))
    return {
        **journal.journal_stats(config.journal),
        "archive_bytes": total,
        "uploaded_bytes": sum(map(size, uploaded)),
        "pending_bytes": sum(map(size, pending)),
        "uploaded_objects": 4 * len(uploaded),
        "projected_30_day_bytes": int(total * 30 * 86400e9 / (end - start))
        if end > start
        else None,
        "projection_note": "based on archived wall-clock span, including collection gaps",
    }


def prune_local(config: Config, now_ns: int) -> None:
    """Delete only acknowledged archives; pending batches and all manifests remain."""
    if not config.bucket:
        return
    journal.bind_destination(config.journal, config.bucket, config.prefix)
    cutoff = now_ns - 7 * 86400 * 1_000_000_000
    with journal.database(config.journal) as connection:
        batches = tuple(
            map(
                dict,
                connection.execute(
                    "SELECT * FROM batches WHERE uploaded_ns IS NOT NULL AND uploaded_ns<?",
                    (cutoff,),
                ).fetchall(),
            )
        )

    def prune_batch(batch: dict[str, Any]) -> None:
        manifest = read_manifest(Path(batch["manifest_path"]))
        tuple(
            map(
                lambda info: safe_path(config.data_dir / "archive", info["path"]).unlink(
                    missing_ok=True
                ),
                manifest["files"].values(),
            )
        )

    tuple(map(prune_batch, batches))
    cached = (config.data_dir / "cache").rglob("*.parquet")
    tuple(
        map(
            lambda path: path.unlink(),
            filter(lambda path: path.stat().st_mtime_ns < cutoff, cached),
        )
    )
    journal.prune_uploaded(config.journal, now_ns - 86400 * 1_000_000_000)
