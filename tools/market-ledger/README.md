# market-ledger

Deep marketplace-history walker + ledger for CNFT venues. Walks certified
immutable-DB history locally, decodes with the shared `mitos-marketplace-decode`
crate (the same source of truth the live modules use), keeps the deep corpus
on-box (sqlite → Parquet), and pushes the hot window to D1.

**NOT a second follower store** — it reads Mithril immutable-DB chunk files
(plain files, no locks), never the live dolos/mitos redb; phase-3 `follow` is
a self-contained chainsync tail (not a mitos companion subscriber). See
`docs/design/MARKET_LEDGER.md` for the full design.

## Modes

```
market-ledger bootstrap --download-dir <dir>          # mithril-client CLI → immutable DB
market-ledger walk --data-dir <dir> --db ledger.db    # decode history → sqlite ledger (resumable)
market-ledger stats --db ledger.db                    # corpus-sanity report
market-ledger seal --db ledger.db --out-dir parquet   # completed months → Parquet (duckdb CLI)
market-ledger upload --db ledger.db --endpoint <url>  # hot window → worker D1 ingest
market-ledger serve --db ledger.db                    # HTTP read surface (compact binary)
market-ledger events --db ledger.db --policy <hex>    # one policy as `chain-events` NDJSON
market-ledger follow --db ledger.db                   # chainsync tip tail (resumes from walk cursor)
```

## Events (the achievements input)

`events` reads the ledger's own rows and writes one `chain-events` line per market fact, in
slot order. It reuses both halves of the existing read path — `serve`'s page builder to
intern the rows, and `chain_events_cardano::market::Collection::from_market_page` to
translate — so a row exported here and the same row fetched over HTTP are the same page, and
the two readers of one ledger cannot drift.

```sh
market-ledger events --db ledger.db --policy e6ba9c0f… --out .tmp/streams2
```

History is what this mode exists for: every predicate on the achievements market axis is an
"ever did X" question, and the live companion feed starts at its deployment rather than at
the collection's first sale. `--partial` states that the walk began after the collection's
first market fact; the tool prints the slot range it wrote so the claim is checkable.

**The transaction's block position is not carried.** Neither the ledger schema nor the
postcard wire stores `tx_index`, so it is written as `0` — the same "the source does not
say" convention the OpenSea adapter uses. It is a coordinate, not identity: it is not hashed
into `EventId`, so a producer that later knows the position can fill it in without rewriting
an id.

## Where it runs

Real runs are **on cardano-infra** (the mitos box): a Mithril snapshot is
~250–280G transient, and the box has the disk + bandwidth. Build/unit-test
locally; bootstrap/walk/seal/upload on the box, under `nice`/`ionice` to protect
the co-tenant tip-follow. On-box prerequisites: the `mithril-client` and `duckdb`
CLIs on PATH.

## Resume

`walk` checkpoints the per-venue cursor **and** the open-book buffer to sqlite
every `--checkpoint-every` blocks. A re-run reloads the buffer and continues
from the cursor — it never re-walks and never re-hits an indexer. `--fresh`
ignores the saved state and restarts from the venue floor.

**Crash-visible progress.** Each checkpoint also writes a small JSON mirror
(`<db>.checkpoint.json`, atomic temp+rename; note the scope key is `scope`, not `venues`, since the mirror moved to the shared `mitos-chain-walk` crate) with the resumable slot/height/hash
+ counters, and a `done:true` marker on completion — so after a crash/kill,
`cat <db>.checkpoint.json` shows exactly where the resumable point is (it never
runs ahead of what a resume would use). Override with `--checkpoint-file`.

**Clean restart.** `market-ledger reset --db … [--parquet <dir>] --yes` deletes
the ledger (db + `-wal`/`-shm`) + checkpoint (+ optional Parquet); without
`--yes` it dry-runs. For automation, `walk --reset-flag <path>`: if that file
exists at startup, the walk wipes + restarts fresh and consumes the flag
(`--reset-parquet` to also clear Parquet). `immutable/` is never touched.

Input/datum resolution is **local-first**: the outref buffer + the spending tx's
`plutus_data` witnesses resolve everything a normal walk needs with zero indexer
calls (a datum_cache → Koios fallback for the rare unrevealed hash-only datum is
a later addition).

## Serve

`serve` is the consumer path: a read microservice over the ledger answering
market-history queries in the compact `market-ledger-wire` postcard format
(consumers PULL from it; the D1 `upload` path is legacy/backfill). It opens the
db read-only per request, so running it against a ledger a walk is actively
writing is fine (WAL, single writer).

```
market-ledger serve --db ledger.db --listen 127.0.0.1:8183
```

- **`GET /health`** (open): row count, slot extent, per-venue walk cursors,
  sealed partitions, and two freshness stats — `freshness_secs` = follower lag
  (`now - block_time(tip_slot)`, where `tip_slot` is the newest block in the
  volatile window; seconds when following, `null` on a walk-only ledger) vs
  `last_event_secs` = time since the last marketplace event (naturally large in
  quiet periods, NOT a lag signal).
- **`GET /events`** (bearer-gated): filters `venue`, `policy` (56-hex),
  `asset` (CIP-14 fingerprint — exclusive with `policy`), `name`
  (asset_name_hex, requires `policy`), `kind` (comma-separated:
  `kind=sold,offer_accepted`), `from_slot`/`to_slot` (inclusive), `limit`.
  Response is `application/octet-stream`: a postcard `EventsPage`
  (version byte first — see `crates/market-ledger-wire` for the format and
  its append-only evolution contract). `?format=json` returns the text-form
  rows instead — the curl/jq debug loop.
- **`GET /listings`** (bearer-gated): current live listings for a policy —
  `?policy=<56hex>[&venue=][&limit=]`. Response is a postcard `ListingsPage`
  (cheapest-first, unpriced last; `floor_lovelace` + `count` in the header;
  `?format=json` debug). `price_lovelace` is the datum **ask** (payout sum);
  fold the venue fee for buyer-price (wayup `ask*50/49`, which matches Anvil to
  the lovelace). The table is a buffer-driven projection of the open book (the
  authoritative un-spent set), so it never carries ghosts; `follow` seeds it
  from the open book at startup and maintains it at tip. ~86% of jpg + ~all
  wayup listings are priced (the rest are hash-only jpg with no on-chain datum).
- **`GET /activity`** (bearer-gated): every policy that has traded lately, in
  one payload — `?days=30,90,365` (the default; up to 6 windows, the widest
  decides who is in the answer). Response is a postcard `ActivityPage`: per
  policy, the last fill's slot, the fills counted per window by kind (`sold`,
  `offer_accepted`, `collection_offer_accepted`), and the live book's size and
  floor (`?format=json` debug). A policy with no fill in the widest window is
  **absent**, and that absence is the answer. Counts are rows as stored, bundle
  members included — what paging `/events` over the same slots would count, and
  not `/count`'s convention. It is one pass over `idx_me_policy_kind_slot`:
  call it on a timer and keep the answer, not per page view. It replaces the
  fold a consumer otherwise builds by paging `/events` and `/listings/scan`.
- **`GET /floor-peaks`** (bearer-gated): how high every policy's floor stood
  lately — `?days=14` (the default; 1 to 90). Response is a postcard
  `FloorPeaksPage`: per policy, its floor now, the **highest that floor stood at
  any slot in the window** (now included), and the live book's size
  (`?format=json` debug, which also says how many of a policy's events could not
  be priced). It answers "was this collection's floor at or over X at least once
  in the last N days" for the whole market, whatever X is. Nothing is recorded to
  answer it: a past floor is a function of the `listed`, `price_change`,
  `delisted` and `sold` rows already kept, so the server replays the window's
  events **backwards from the live book** (`serve/floors.rs`) and reads the floor
  once a slot. A policy is in the answer when it has something listed now or its
  book moved in the window. An event whose earlier ask cannot be read — a
  hash-only jpg listing — is undone as "not priced", so a peak can be understated
  for such a book and never overstated by one. It reads every listing event in
  the window: call it on a timer and keep the answer.
  `?price=buyer` puts every floor and peak in **what a buyer pays** — each
  listing's ask with its own venue's fee on top (Wayup's `ask/49`, an ADA at
  least; jpg.store's is inside the ask) — which is the number a marketplace
  shows. The default, `ask`, is the datum ask. This is the one place the server
  folds a fee, and it has to: a book spans two venues that charge differently,
  so its cheapest-to-buy listing is not always its lowest ask, and a reader
  cannot recover a past moment's from a peak in asks. The page's last field,
  `basis`, says which it is in; a page from a server older than the field does
  not decode, so a reader that asked for buyer prices is never handed asks.
- **Pagination** (on `/events`) is keyset `(slot, rowid)`: follow `next_cursor`
  until it is absent. Treat the cursor as opaque. A concurrent new-venue backfill can
  insert rows at slots a paging client already passed — pagination is a
  stream over the corpus as-of-passage; re-query for an authoritative read.
- **Auth**: `MARKET_LEDGER_TOKEN` env (own secret, deliberately not
  `MITOS_AUTH_TOKEN` so the two services rotate independently). Unset ⇒ open
  mode with a startup warning — fine on loopback, set it before tunnelling.
- Responses gzip when the client sends `Accept-Encoding` (use
  `curl --compressed`); CORS is permissive so browser/WASM consumers can call
  through a CF tunnel directly.

Smoke:

```
curl -s localhost:8183/health | jq
curl -s "localhost:8183/events?policy=<56hex>&kind=sold&limit=5&format=json" \
  -H "Authorization: Bearer $MARKET_LEDGER_TOKEN" | jq
curl -s --compressed "localhost:8183/events?policy=<56hex>&kind=sold" \
  -H "Authorization: Bearer $MARKET_LEDGER_TOKEN" -o page.bin && xxd page.bin | head  # byte 0 == 01
```

## Follow

`follow` keeps the ledger tip-current via a self-contained pallas-network
chainsync + blockfetch tail — the same `process_tx` pipeline as walk, fed from
a peer instead of chunk files. It intersects at the persisted walk cursor, so
the flow is: walk a fresh snapshot to near-tip, then `follow` (the buffer is
warm — the persisted outref buffer IS the inputs cache). Peer via `--peer` /
`MARKET_LEDGER_PEER` (default: the IOG backbone relay; point it at a localhost
dolos o7s listener if one exists).

Rollback safety = a volatile window: raw CBOR for the last `--volatile-blocks`
(k, default 2160) blocks is kept in sqlite; the boundary checkpoint (cursor +
buffer, same tables walk uses) trails k blocks behind tip. `RollBackward` →
truncate events/blocks past the point, rebuild the live buffer from boundary +
replay. Kill it any time — restart resumes from the newest volatile block
(validated: SIGTERM mid-run, clean resume, 0 rows lost). Rollbacks deeper than
k abort with a re-walk instruction (beyond Ouroboros finality — shouldn't
happen).

Measured (2026-07-22, backbone relay): catch-up ~75 blocks/s including
boundary checkpointing; a 28h gap (4.9k blocks) closed in ~66s.

## Validation (acceptance — run on-box after a bounded walk)

1. **D1 cross-check.** Walk the slot range the D1 firehose already covers
   (`--from-slot <D1 window floor> --max-blocks <n>`), then row-diff the ledger's
   `sold` / `listed` / `offer_accepted` rows against a D1 export of the same
   window. Every divergence is a walk bug or a known Koios-era gap — both worth
   finding. This is also where the best-effort **stake fields** get tuned to
   firehose parity.
2. **Named fixture.** The SpaceBud #9668 sale (tx `1abb0f60…`) must land
   `price_lovelace = 980 ADA`, `buyer_price_lovelace = 1000 ADA` (the +20 ADA
   Wayup-settled on-top fee folded into buyer price).
3. **Resume-equivalence.** A single walk `A→C` must produce the same rows as
   `A→B`, checkpoint, then resume `B→C` (INSERT OR IGNORE + the persisted buffer
   make this hold). Verify with `stats` + a row count/hash over both runs.
4. **Corpus sanity** (`market-ledger stats`): fills/month vs known market
   history, venue split, and the buyer-price premium (jpg-era ≈ 0%, Wayup and
   Wayup-settled-jpg ≈ +2%).

## Notes from project-ledger (2026-08-19) — worth checking here

`project-ledger` reuses this walker's resolution model and hit a class of bug in
it. Neither item is known to be wrong here; both are worth confirming, because
the failure is silent and the numbers look plausible either way.

**1. The buffer only resolves WATCHED credentials, and the fallback rung may be
off.** `project-ledger`'s ladder is the same shape — `outref_buffer` →
`outref_cache` → Koios. The buffer holds only outputs the walk recognised as
belonging to a tracked party, so it resolves a tracked wallet spending its own
prior output and nothing else. Every input from a stranger falls through. When
that walk was run `--remote offline`, 96.4% of transactions ended up with at
least one unresolved input.

The consequence is not just missing attribution. Change is recognised by asking
whether an output returns to a wallet that FUNDED the transaction, so with no
resolved inputs there are no known funders and a wallet's own change is
indistinguishable from an incoming payment. **Gross throughput gets booked as
income.** One script address showed 115M ₳ "received" against a net of 305k.

Here, the venue set is static and the buffer covers venue outputs, so the
exposure is narrower — but any figure derived by summing per-output rows rather
than net deltas is worth auditing against the same question: *could this row be
the wallet's own change?*

**2. There is a LOCAL rung available, and it is better than Koios.** The
snapshot already contains every one of these outputs — an input references an
output in an earlier block of the same certified immutable DB. Going to an
indexer for data on the local disk is slower per ref, rate-limited, and makes a
rebootstrap re-fetch what it already had.

`project-ledger` now implements this as `resolve-local` (see its `local.rs`):
a walk records refs it could not resolve into `wanted_outref`, a scan matches
those transaction hashes against the snapshot and writes their outputs into
`outref_cache`, and a re-walk books correctly. It is directly portable — the
tables and the ladder are the same — and it would let this walker drop its Koios
dependency for inputs entirely, keeping it only for hash-only datums whose
preimage never appears in the spending tx.

Matching is by transaction hash rather than by ref, and caches ALL outputs of a
found transaction: having paid to decode it, the marginal cost of the rest is a
row each, and it spares a future pass.

## Deferred optimizations

Chunk-level fast-skip + `read_blocks_from_point` resume (avoid decoding pre-floor
blocks), a persistent `datum_cache` fronting Koios, and in-process DuckDB for
`serve` mode (union view over sealed Parquet + live sqlite, behind the existing
`serve/db.rs` seam; `--parquet-dir` is already plumbed).
