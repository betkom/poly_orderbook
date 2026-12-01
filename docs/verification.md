# Verification and practical limits

## Automated checks

- Pure reducer fixtures cover absolute quantities, deletes, decimal precision, snapshot
  replacement, batched atomicity, source timestamp regressions, trades, ticks, and resolution.
- Journal tests reopen connections, verify ordered durable records, test transactional
  progress, and mark interrupted recordings as gaps.
- Archive tests interrupt a batch after files are written but before cursor commit, verify
  identical checksums after recovery, split batches at frame boundaries, reject corrupt
  files/path traversal, and simulate failed S3 verification without publishing a manifest.
- Replay tests check independent expected book states across batches, retain coverage gaps, verify
  playback timing at all supported speeds, and inspect exported Parquet.
- A real loopback WebSocket server exercises subscribe, snapshot ingestion, heartbeats,
  resolution, unsubscribe, and closure. Low disk and failed journal writes stop collection.
- CLI tests run the demo, list/status, replay, and export as separate subprocesses.
- Streamlit AppTest checks market-specific books, stepping/seeking, manual setup, category and
  market navigation, P&L measure changes, partial results, and API failure recovery.
  Replay tests preserve selection across views, distinguish real data from demos, and
  refresh a collecting market into replay when its first batch becomes available.
- Position fixtures cover exact-decimal wallet aggregation across both outcomes, OPEN/CLOSED
  cursor pagination, mismatched markets, invalid economics, and incomplete coverage.
- Automatic-selection fixtures cover category filters, trading eligibility, duplicates,
  pagination, and insufficient eligible markets.

The suite uses synthetic data and AWS stubs; it never requires AWS credentials or sends
orders. Live validation uses the public Polymarket market-data API only.

## Observed during implementation

- The audited suite has 56 cases, including the pending-to-ready real-market replay
  regression. All passed along with Ruff lint/format and strict
  mypy checks. Selected retained tests also detected eight deliberately injected faults.
- The source distribution and wheel built successfully; the wheel includes the CLI and UI
  and excludes local recordings and credential files.
- Two bounded live runs received snapshots and price changes and successfully replayed them.
  The final run took 37.68 seconds including connection/shutdown, recorded one snapshot and
  three price changes for the inspected outcome, and produced 39,332 bytes of Parquet.
- Five cached seeks on that small recording had a median of 54.79 ms on the development
  machine. This is a smoke measurement, not a capacity or latency guarantee.
- Browser inspection confirmed that jumping into the synthetic disconnect hides prices
  and depth and displays the gap. S3 pagination, retries, selective caching, and retention
  were verified with stubs; no real AWS upload was performed.

- A read-only live check on December 1, 2026 selected all nine automatic category contracts.
  The first tech market returned 200 open/closed positions across 156 wallets; all API pages
  loaded and both winner and loser rankings were nonempty. Browser inspection confirmed
  the selected-market scope, P&L measures, leader summaries, and detailed ranking tabs.

## Longer acceptance session

After selecting 10 active market slugs in your local configuration:

```sh
uv run poly_orderbook record --duration 7200
```

Disconnect the network briefly during the session. Confirm status logs show a coverage gap,
fresh snapshots arrive after reconnecting, and replay hides the book within the gap. Compare
`poly_orderbook status` before and after to measure actual storage growth. If using S3, temporarily
remove network access and confirm the backlog drains after `sync`.

The two-hour/10-market live soak is a manual acceptance exercise, not part of the fast test
suite. Cost projections should use a representative session because message rates differ
greatly by market. Do not infer production capacity from the small synthetic demo.

## Current limits

- Collection runs only while your laptop and the recorder process are running.
- Timestamp seeking assumes a reasonably stable system UTC clock; frame cursors determine order.
- The visual explorer loads a selected asset/window into memory and supports windows up to
  one hour. Very busy markets can need shorter windows; exports support broader analysis.
- S3 integration is tested using request stubs. A real AWS round trip requires your bucket
  and credentials. The app never provisions infrastructure or changes account settings.
- No source sequence guarantee, retrospective full-depth backfill, trading, or execution simulation.
