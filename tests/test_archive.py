import io
import json
from dataclasses import replace
from pathlib import Path

import boto3
import pyarrow.parquet as pq
import pytest
from botocore.exceptions import ClientError
from botocore.response import StreamingBody
from botocore.stub import Stubber

from poly_orderbook import journal
from poly_orderbook.archive import (
    checksum,
    local_manifests,
    safe_path,
    seal_pending,
    validate_manifest,
)
from poly_orderbook.config import Config
from poly_orderbook.domain import book_data, dumps
from poly_orderbook.s3 import cached_dataset, prune_local, refresh_catalog, upload_batch


def setup_recording(tmp_path):
    config = Config(data_dir=tmp_path, checkpoint_seconds=1)
    journal.initialize(config.journal)
    journal.start_recording(
        config.journal,
        "synthetic",
        1,
        (
            {
                "market_id": "demo",
                "slug": "demo",
                "question": "Synthetic demonstration?",
                "asset_ids": ["yes", "no"],
                "outcomes": ["Yes", "No"],
                "protocol": "demo",
            },
        ),
    )
    messages = (
        {
            "event_type": "book",
            "asset_id": "yes",
            "bids": [{"price": "0.4", "size": "10"}],
            "asks": [{"price": "0.6", "size": "5"}],
        },
        {
            "event_type": "price_change",
            "timestamp": "1",
            "price_changes": [{"asset_id": "yes", "price": "0.4", "size": "3", "side": "BUY"}],
        },
        {"__control__": "gap", "reason": "test disconnect"},
        {"event_type": "book", "asset_id": "yes", "bids": [], "asks": []},
    )
    tuple(
        map(
            lambda pair: journal.append_frame(
                config.journal,
                "synthetic",
                "connection",
                (pair[0] + 1) * 1_000_000_000,
                pair[0] * 1_000_000_000,
                dumps(pair[1]),
            ),
            enumerate(messages),
        )
    )
    return config


def test_seal_recovery_and_checkpoint_equivalence(tmp_path, monkeypatch):
    config = setup_recording(tmp_path)
    original = journal.commit_batch
    monkeypatch.setattr(
        journal,
        "commit_batch",
        lambda *args: (_ for _ in ()).throw(
            RuntimeError("simulated crash after files, before SQLite commit")
        ),
    )
    with pytest.raises(RuntimeError):
        seal_pending(config, force=True, now_ns=5_000_000_000)
    manifest = local_manifests(config)[0]
    checksums = dict(map(lambda item: (item[0], item[1]["sha256"]), manifest["files"].items()))
    monkeypatch.setattr(journal, "commit_batch", original)
    seal_pending(config, force=True, now_ns=5_000_000_000)
    assert checksums == dict(
        map(lambda item: (item[0], item[1]["sha256"]), local_manifests(config)[0]["files"].items())
    )
    assert seal_pending(config, force=True, now_ns=6_000_000_000) == ()
    checkpoint_path = tmp_path / "archive" / manifest["files"]["checkpoints"]["path"]
    rows = pq.ParquetFile(checkpoint_path).read().to_pylist()
    expected = journal.load_progress(config.journal, "synthetic")[1]["yes"]
    assert json.loads(rows[-1]["books_json"])["yes"] == book_data(expected)


def test_corrupt_cache_is_not_trusted_and_paths_cannot_escape(tmp_path):
    config = setup_recording(tmp_path)
    seal_pending(config, force=True, now_ns=5_000_000_000)
    manifest = local_manifests(config)[0]
    path = cached_dataset(config, manifest, "events")
    path.write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="checksum"):
        cached_dataset(config, manifest, "events")
    with pytest.raises(ValueError, match="escapes"):
        safe_path(tmp_path, "../outside")


def test_failed_s3_upload_never_publishes_manifest(tmp_path, monkeypatch):
    config = replace(setup_recording(tmp_path), bucket="synthetic-bucket")
    seal_pending(config, force=True, now_ns=5_000_000_000)
    client = boto3.client(
        "s3", region_name="us-east-1", aws_access_key_id="testing", aws_secret_access_key="testing"
    )
    calls = []
    monkeypatch.setattr(client, "upload_file", lambda *args, **kwargs: calls.append(args[2]))
    with Stubber(client) as stubber:
        stubber.add_client_error("head_object", "ServiceUnavailable", http_status_code=503)
        with pytest.raises(ClientError, match="ServiceUnavailable"):
            upload_batch(
                config,
                client,
                Path(local_manifests(config)[0]["manifest_path"]),
            )
    assert len(calls) == 1
    assert len(journal.pending_batches(config.journal)) == 1


def test_batch_limit_splits_only_at_frame_boundaries(tmp_path):
    config = replace(setup_recording(tmp_path), batch_bytes=1)
    seal_pending(config, force=True, now_ns=5_000_000_000)
    manifests = local_manifests(config)
    assert len(manifests) == 4
    assert tuple(map(lambda item: item["start_frame"], manifests)) == (1, 2, 3, 4)
    assert all(
        checksum(tmp_path / "archive" / item["files"]["raw"]["path"])
        == item["files"]["raw"]["sha256"]
        for item in manifests
    )


def test_s3_retry_uses_same_keys_and_publishes_manifest_last(tmp_path, monkeypatch):
    config = replace(setup_recording(tmp_path), bucket="synthetic-bucket")
    seal_pending(config, force=True, now_ns=5_000_000_000)
    manifest = local_manifests(config)[0]
    client = boto3.client(
        "s3", region_name="us-east-1", aws_access_key_id="testing", aws_secret_access_key="testing"
    )
    calls = []
    monkeypatch.setattr(client, "upload_file", lambda *args, **kwargs: calls.append(args[2]))

    def retry():
        with Stubber(client) as stubber:
            tuple(
                map(
                    lambda info: stubber.add_response(
                        "head_object",
                        {
                            "ContentLength": info["bytes"],
                            "Metadata": {"sha256": info["sha256"]},
                        },
                        {"Bucket": config.bucket, "Key": f"{config.prefix}/{info['path']}"},
                    ),
                    manifest["files"].values(),
                )
            )
            stubber.add_response("put_object", {})
            assert upload_batch(config, client, Path(manifest["manifest_path"])) > 0
            stubber.assert_no_pending_responses()

    retry()
    retry()
    assert calls[:3] == calls[3:]
    assert journal.pending_batches(config.journal) == ()


def test_manifest_validation_rejects_traversal_and_invalid_versions(tmp_path):
    config = setup_recording(tmp_path)
    seal_pending(config, force=True, now_ns=5_000_000_000)
    manifest = local_manifests(config)[0]
    with pytest.raises(ValueError, match="schema"):
        validate_manifest({**manifest, "schema_version": 999})
    with pytest.raises(ValueError, match="path"):
        validate_manifest(
            {
                **manifest,
                "files": {
                    **manifest["files"],
                    "events": {**manifest["files"]["events"], "path": "events/../../outside"},
                },
            }
        )


def test_remote_catalog_paginates_and_downloads_only_requested_dataset(tmp_path, monkeypatch):
    source = setup_recording(tmp_path / "source")
    seal_pending(source, force=True, now_ns=5_000_000_000)
    manifest = local_manifests(source)[0]
    path = Path(manifest["manifest_path"])
    key = "poly_orderbook/" + path.relative_to(source.data_dir / "archive").as_posix()
    body = path.read_bytes()
    reader = Config(data_dir=tmp_path / "reader", bucket="synthetic-bucket")
    client = boto3.client(
        "s3", region_name="us-east-1", aws_access_key_id="testing", aws_secret_access_key="testing"
    )
    with Stubber(client) as stubber:
        stubber.add_response(
            "list_objects_v2",
            {"IsTruncated": True, "NextContinuationToken": "next", "Contents": [{"Key": key}]},
            {"Bucket": reader.bucket, "Prefix": "poly_orderbook/manifests/"},
        )
        stubber.add_response(
            "get_object",
            {"Body": StreamingBody(io.BytesIO(body), len(body))},
            {"Bucket": reader.bucket, "Key": key},
        )
        stubber.add_response(
            "list_objects_v2",
            {"IsTruncated": False, "Contents": []},
            {
                "Bucket": reader.bucket,
                "Prefix": "poly_orderbook/manifests/",
                "ContinuationToken": "next",
            },
        )
        assert refresh_catalog(reader, client) == 1
        stubber.assert_no_pending_responses()
    assert not tuple((reader.data_dir / "cache").rglob("*.parquet"))
    downloaded = []

    def download(bucket, key, filename):
        downloaded.append(key)
        Path(filename).write_bytes(
            (source.data_dir / "archive" / manifest["files"]["events"]["path"]).read_bytes()
        )

    monkeypatch.setattr(client, "download_file", download)
    first = cached_dataset(reader, manifest, "events", client)
    assert cached_dataset(reader, manifest, "events", client) == first
    assert downloaded == [f"poly_orderbook/{manifest['files']['events']['path']}"]


def test_retention_never_deletes_pending_or_local_only_recordings(tmp_path):
    config = setup_recording(tmp_path)
    seal_pending(config, force=True, now_ns=5_000_000_000)
    manifest = local_manifests(config)[0]
    raw = config.data_dir / "archive" / manifest["files"]["raw"]["path"]
    later = 10 * 86400 * 1_000_000_000
    cloud = replace(config, bucket="synthetic-bucket")
    prune_local(cloud, later)
    assert raw.exists()
    journal.mark_uploaded(config.journal, manifest["batch_id"], 1)
    prune_local(config, later)
    assert raw.exists()
    prune_local(cloud, later)
    assert not raw.exists()
    assert Path(manifest["manifest_path"]).exists()
