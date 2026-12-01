# Engineering decisions, explained

## 1. Pure transformations, effects at the edges

The core relation is `new_books = apply_events(previous_books, events)`. Frozen data classes
and immutable tuples represent events and books. Updating a price level creates a new
dictionary and book; it never changes the input. This makes an old state safe to retain
for replay and makes failures reproducible.

`map` turns frames into normalized events, `filter` selects an asset or relevant archive
batches, and `reduce` folds events into book state. `itertools.accumulate` produces the
intermediate states for visual playback in linear time. Explicit loops remain at effect
boundaries: waiting for socket messages, reconnecting, and draining bounded archive batches.
Those loops express ongoing I/O; replacing them with recursion would risk exhausting the stack.

## 2. Record raw data before interpreting it

A feed schema can change, or our parser can have a bug. Saving the original frame before
normalizing it preserves the evidence needed to fix and reprocess the pipeline later.
SQLite transactions, WAL mode, and FULL synchronization acknowledge frames only after
their journal write succeeds. The app stops if it cannot write, rather than silently losing data.

Unknown event types are retained and ignored by the reducer. A malformed known book update
invalidates continuity and triggers a reconnect. The whole frame is parsed before any
book updates are published, preventing half-applied multi-asset messages.

## 3. Receive order is different from source time

Source timestamps can repeat or move backward. Each journal frame therefore has an increasing
index, and each event has a position within that frame. Replay uses that order, not timestamp
sorting. Source time is still stored for analysis. Monotonic receipt time controls playback
within a connection; UTC receipt intervals connect recording sessions.

Wall-clock time is assumed stable for timestamp seeking. A large forward jump or laptop
sleep forces a new connection. Source-time regressions are covered by tests. A large system
clock correction can still make timestamp-based analysis confusing; event cursors remain the
authoritative ordering.

## 4. Price changes replace quantities

Polymarket's `price_change.size` is the new aggregate quantity at a price, not an amount to
add. Setting it twice is safe; adding it twice would invent liquidity. Zero removes a level.
A complete `book` snapshot replaces both sides. Trade notifications do not independently
change the book, since the feed separately communicates book state.

Prices and quantities use `Decimal` and are archived in decimal columns with 38 digits of
precision and 18 fractional digits. Values that cannot fit are rejected, never silently rounded.
Source JSON remains available even when validation fails.

Metadata may expose both legacy token IDs and future position IDs for the same market.
The discovery adapter follows the market's protocol version instead of treating those IDs
as interchangeable. A public live-feed test revealed this migration case, and a regression
test now covers both identifiers appearing together.

## 5. Durable local ingestion, optional cloud delivery

S3 is object storage, not a file we append to for every message. The app batches data into
compressed Parquet objects: fewer requests and better analytical reads. Raw frames, normalized
events, and checkpoints are separate datasets because they answer different questions.

A deterministic batch ID is derived from recording ID and frame range. Files are written
before the processing cursor advances in SQLite. A crash in between replays the same frames
and reproduces the same batch. S3 receives all three verified files before the manifest is
published. Retrying an upload uses the same keys instead of inventing another batch.

This is idempotent derivation and delivery, not a claim of exactly-once source capture.
Two identical payloads received at different positions are preserved: they may be distinct
source events. Upload failures leave a visible backlog while local collection continues.

## 6. Checkpoints accelerate seeking; they cannot repair history

Every minute, and at each batch boundary, we save the full reconstructed state and its frame
cursor. Seeking loads the latest preceding checkpoint, then applies only subsequent events.
The recorder and replay use the same reducer, so both agree on the meaning of an update.

A disconnect, crash, or malformed event makes the book unavailable until a fresh WebSocket
snapshot. A checkpoint copied from an invalid book stays invalid. The app never interpolates
depth across an interruption. Recovery conservatively marks the gap from the last observed
frame; this can mark some quiet time unavailable, which is preferable to inventing coverage.

The public stream does not expose a contiguous exchange sequence counter. “Recorded” means
we observed a healthy connection and reconstructed its messages; it is not proof that the
exchange delivered every change. Best-price checks can detect some inconsistencies but not
all missing depth updates. REST books are not merged into the live stream: without a shared
sequence boundary, that would risk applying updates to an incompatible snapshot.

## 7. Recovery and retention favor keeping evidence

Only one collector can own a local journal. A second OS-level lock serializes batch writers.
SQLite commits batch registration and its processing cursor in one transaction. Unclosed
recordings receive a recovery gap when the next collector starts.

Raw journal rows are eligible for removal after 24 hours only if their batch was uploaded.
Local archived files are eligible after seven days only if uploaded; remote copies and
manifests remain. Replay downloads relevant datasets and verifies checksums. Download caches
expire after seven days without use. Without S3, no recording data is automatically removed.

## 8. Market identity separates price data from trader economics

The order book says how many shares are available at each price. It does not say which
wallet owns an order or how much that wallet paid. Trader profit/loss therefore comes
from Polymarket's public positions API, using the market's on-chain **condition ID**.
This is different from Gamma's market ID and either outcome's token ID. New recordings
preserve the condition ID; older recordings resolve it from their market slug when needed.

A wallet may hold both Yes and No, or have sold its position already. We fetch OPEN and
CLOSED pages and add each wallet's realized and unrealized amounts across its outcome
positions **before** ranking it. Sorting individual positions first would mistake a
winning side for a winning wallet. Decimal arithmetic preserves supplied money values;
conversion to floats happens only in display tables. API economics are displayed as
reported, without subtracting fees a second time.

Fetching positions is an I/O effect; parsing, grouping, summing, and ranking are pure
functions over frozen data. Repeated cursors, mismatched market IDs, invalid amounts, and
duplicate wallet/token pairs fail visibly. Request/page bounds keep the UI responsive;
a truncated fetch is labeled partial instead of claiming an exchange-wide leaderboard.
The snapshot is cached in memory, separate from immutable historical order book archives.

## 9. Automatic selection uses an explicit, repeatable rule

“Top” means highest 24-hour volume among tradable binary contracts, not forecast quality
or trader profit. Polymarket's category tags supply membership. We request descending
volume pages, filter unsupported/closed/nontrading contracts, and use `reduce` to retain
three distinct markets in each category. Cross-category duplicates go to Tech, then
Sports, then Politics; the later category takes its next eligible contract.

The recorder resolves its nine contracts once at startup. Keeping a fixed watchlist
avoids mixing changing populations in one recording. The UI can refresh current leaders
independently; recorded market navigation always uses the actual archive metadata.

## Source contracts

- [Polymarket WebSocket specification](https://docs.polymarket.com/asyncapi.json)
- [Market discovery and protocol identifiers](https://docs.polymarket.com/market-data/discover-markets)
- [Python sqlite3 transactions](https://docs.python.org/3/library/sqlite3.html)
- [Public positions and pagination schema](https://data-api.polymarket.com/v2/openapi.json)
- [Gamma markets filtering and ordering](https://docs.polymarket.com/api-reference/markets/list-markets)
