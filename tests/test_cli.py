import argparse
import json
import subprocess
import sys

import pyarrow.parquet as pq
import pytest

from poly_orderbook.cli import timestamp
from poly_orderbook.timestamps import format_timestamp


def test_offline_cli_demo_replay_export_and_status(tmp_path):
    config = tmp_path / "config.toml"
    config.write_text('data_dir = "recordings"\n')

    def run(*args):
        result = subprocess.run(
            [sys.executable, "-m", "poly_orderbook.cli", *args, "--config", str(config)],
            capture_output=True,
            text=True,
        )
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)

    demo = run("demo")
    replay = run("replay", "--asset", "demo-yes", "--at", "2026-01-01T00:00:30Z")
    assert replay["book"]["available"] is True
    assert run("status")["archive_bytes"] > 0
    assert run("list")[0]["recording_id"] == demo["recording_id"]
    run(
        "export",
        "--asset",
        "demo-yes",
        "--start",
        demo["start"],
        "--end",
        demo["end"],
        "--output",
        str(tmp_path / "export"),
    )
    rows = pq.ParquetFile(tmp_path / "export/events.parquet").read().to_pylist()
    assert rows
    assert {row["asset_id"] for row in rows} == {"demo-yes", "*"}
    assert min(row["received_ns"] for row in rows) == timestamp(demo["start"])
    assert max(row["received_ns"] for row in rows) == timestamp(demo["end"])


def test_timezone_is_required_and_equivalent_offsets_match():
    assert timestamp("2026-01-01T01:00:00+01:00") == timestamp("2026-01-01T00:00:00Z")
    with pytest.raises(argparse.ArgumentTypeError):
        timestamp("2026-01-01T00:00:00")


def test_nanosecond_input_and_ui_boundary_round_trip():
    value = timestamp("2026-01-01T00:00:00Z") + 123456789
    assert timestamp(format_timestamp(value)) == value
    assert timestamp("2026-01-01T01:00:00.123456789+01:00") == value
