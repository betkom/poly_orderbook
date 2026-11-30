# poly_orderbook

Record Polymarket order books on your laptop, archive them locally or to S3, and replay
them in a visual explorer. No Railway, trading account, wallet, or API key is needed for
Polymarket's public market feed. S3 is optional; AWS keys load from the Git-ignored `.env`
file beside `config.toml` (see `.env.example`).

## Try it without accounts

Install [uv](https://docs.astral.sh/uv/getting-started/installation/), then run from this directory:

```sh
uv sync --locked --group dev
cp config.example.toml config.toml
uv run poly_orderbook demo
uv run poly_orderbook ui
```

Open [the local explorer](http://localhost:8501). The synthetic recording includes both
outcomes, trades, a tick-size change, a disconnect from 00:01:00 to 00:01:20 UTC, and resolution.
Select a frame, step forward/back, or play at 1×, 5×, or 20×. Prices and quantities in the
table preserve their original decimal precision; charts use floats only for presentation.

Python 3.12 is selected by `.python-version`. uv downloads it if necessary. A blank `bucket`
keeps all operations local and incurs no cloud charges. Configuration, recordings, caches,
and credential files are ignored by Git.

## Record real markets

```sh
uv run poly_orderbook markets https://polymarket.com/event/YOUR-EVENT-SLUG
```

This lists market slugs and their two outcome asset IDs. Put **specific market slugs** in
the `markets` array in `config.toml` (up to 10). An event containing several markets must
be narrowed to a market; the app will not silently subscribe to all of them.

```sh
uv run poly_orderbook record --duration 120
uv run poly_orderbook list
uv run poly_orderbook status
uv run poly_orderbook ui
```

The UI shows your configured watchlist even before any data is recorded. Click **Check
watchlist** to resolve event links and select individual open contracts. Multi-contract
links need explicit choices; the UI provides a `markets = [...]` snippet to copy into
`config.toml` without overwriting your file. The **Recorded market** selector shows only
saved recordings. Adding URLs does not start the collector; run `record` in another terminal
and refresh archives after a batch seals (or stop recording to seal immediately).

Configuration currently uses TOML (`config.toml`), not YAML (`config.yml`). To load a
configuration from another location, pass `--config /path/to/config.toml` to the command.

Omit `--duration` to collect until Ctrl+C. Keep your laptop running and awake. On shutdown
the app seals remaining frames into a batch; during collection batches seal every five
minutes, at 32 MiB of raw payload, or at 20,000 frames, whichever comes first. Replay sees
sealed batches, not unfinished journal rows. The 2 GiB free-space guard stops ingestion
before exhausting your disk. JSON status messages go to stderr; command results go to stdout.

## Replay and export

```sh
uv run poly_orderbook replay --asset demo-yes --at 2026-01-01T00:00:30Z
uv run poly_orderbook export --asset demo-yes \
  --start 2026-01-01T00:00:00Z --end 2026-01-01T00:03:00Z \
  --output data/exports/demo
```

If an asset exists in multiple recordings, add `--recording ID` from `poly_orderbook list`.
Exports contain `events.parquet`, `coverage.parquet`, and `initial_book.json`. Timestamps
must include an explicit timezone. The UI displays UTC and limits individual replay windows
to one hour so it does not load an entire multi-day recording into memory.

```python
import duckdb

with duckdb.connect() as db:
    trades = db.execute("""
        SELECT asset_id, count(*) AS trade_notifications, sum(size) AS contracts
        FROM read_parquet('data/exports/demo/events.parquet')
        WHERE kind = 'trade'
        GROUP BY asset_id
    """).fetchall()
```

These are feed notifications, not a guaranteed complete exchange-wide trade ledger.

## How the pipeline works

```mermaid
flowchart LR
    P[Polymarket WebSocket] --> J[SQLite raw journal]
    J --> R[Pure book reducer]
    R --> B[Parquet batches + checkpoints]
    B --> S[Optional S3 archive]
    B --> D[DuckDB replay]
    S --> C[Verified local cache]
    C --> D
    D --> U[Streamlit explorer]
```

The **raw journal** is a durable receipt for each frame. **Normalized events** give those
frames a consistent analytical shape. **Checkpoints** save reconstructed books so seeking
does not require replaying from the beginning. **Manifests** commit complete batches and
store checksums; readers ignore unfinished uploads. This is a small version of a data lake
pipeline, without needing a broker or separate database server.

See [engineering decisions](docs/decisions.md) for a beginner-oriented explanation and
[S3 setup](docs/s3.md) for optional cloud storage.

## Verification

```sh
uv run pytest
uv run ruff check .
uv run ruff format --check .
uv run mypy
uv run python scripts/check_secrets.py --tracked
```

Tests run offline, including a real local WebSocket server, Streamlit UI interactions,
CLI exports, process-crash recovery, and AWS request stubs. Loopback networking is required
for the socket test. CI runs the same checks. See [validation and limitations](docs/verification.md).
