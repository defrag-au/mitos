# wallet-sieve

One wallet's flow story, excavated from raw chain bytes on demand.

Family B (see the root README): reads Mithril immutable chunk files directly.

The trick is that **the sieve passes need no index at all** — a wallet's
28-byte credentials are searched for as raw bytes across the chunk files, and
CBOR is decoded only for blocks that hit. Only *sender resolution* needs the
tx-index. Scanning machinery lives in `crates/chain-sieve`, shared with every
other "needle in 225 GB" tool.

## Three passes

| pass | flag | what it finds |
|---|---|---|
| **A. cred scan** | always | every output paying the wallet, and — via change outputs — most spends |
| **B. sweeps** | `--sweeps` | change-less spends, by searching the wallet's own tx hashes (a spending tx names its source hash in raw bytes) |
| **C. resolve** | `--resolve` | the *senders* behind receipts: one tx-index point lookup per foreign input |

⚠️ **Pass B is off by default because it was measured near-useless** — 2 of 870
transactions on a real wallet. It is kept because "measured not worth it" and
"not implemented" are different claims, and the flag lets the next person
re-measure rather than re-derive.

MEASURED 2026-08-25 on cardano-infra ($djo, full history): pass A **71.5 s for
225.5 GB at 3.15 GB/s**, zero false-positive blocks; resolve 150.3 s with early
exit.

## Commands

```bash
# One-shot, JSONL out.
wallet-sieve scan --data-dir <db> --target <$handle | addr | stake> \
    [--resolve --index-dir <tx-index>] [--sweeps]

# Hosted read surface: per-wallet cache, incremental refresh from a chunk
# cursor, bearer auth. Same shape as market-ledger serve.
wallet-sieve serve --data-dir <db> [--index-dir <tx-index>] [--db <cache>]
```

| route | what |
|---|---|
| `GET /flows/{target}` | job state + what is cached |
| `POST /flows/{target}/refresh` | scan or top up this wallet |
| `GET /flows/{target}/events` | the flow feed |
| `GET /flows/{target}/tx/{hash}` | one transaction |
| `POST /qualifying` | queue a batched count of qualifying transactions |
| `GET /qualifying/{job}` | that job's state and counts |
| `GET /health` | |

A target is a `$handle`, a payment address, or a stake key.

## Qualifying transactions (`sieve-activity` lane)

A count-only answer to "how many trades did these wallets make lately",
for up to 50 stakes per request. Bearer auth like every other data route.

```text
POST /qualifying   {"stakes": ["stake1…", …], "window_days": 180}
→ 202 {"job": "q…", "stakes": 2, "window_days": 180}

GET /qualifying/{job}
→ 200 {"job": "q…", "state": "queued"|"running"|"done"|"failed",
       "error": null, "window_days": 180, "from_slot": 1…, "to_slot": 1…,
       "counts": [{"stake": "stake1…", "qualifying_txs": 7,
                   "by_kind": {"dex": 4, "nft_buy": 1, "nft_sale": 1,
                               "listing": 1, "offer": 0, "other_market": 0}}]}
```

- `stakes`: 1–50 distinct mainnet key-hash stake addresses (script stakes are
  refused). `window_days`: default 180, 1 to `--qualifying-max-window-days`
  (default 730). Anything else is a `400` with the reason as the body.
- `counts` is empty until `done`, then one entry per stake asked, zeros
  included. `from_slot`/`to_slot` are null until `done`. An unknown job, or
  one that finished more than an hour ago, is a `404`.

**What counts.** A transaction found for the wallet in `[now − window, tip]`
**and signed by the wallet** counts **once** when it (a) pays to or spends
from an output at an
allow-listed script — DEX order/request/pool/book contracts and NFT
marketplace sale/offer contracts — or (b) has a market-ledger event of any
kind (`sold`, `offer_accepted`, `collection_offer_accepted`, `listed`,
`price_change`, `delisted`, `offer_created`, `offer_updated`,
`offer_cancelled`). Plain transfers and unknown scripts count for nothing.
Each tx lands in its first matching kind, in this precedence: `nft_buy` /
`nft_sale` (a settlement; side from the ledger's buyer/seller stake, else who
received the asset) → `listing` → `offer` → `dex` → `other_market` (a
marketplace contract the ledger did not label). Rules and limits:
`src/qualify.rs`.

**Signed by the wallet** means a vkey witness whose `blake2b-224(pubkey)` is
the target's stake key hash or a payment key hash seen on one of its outputs
(base addresses carrying its stake credential) anywhere in the window. The
witness set is read only for transactions the sieve already matched — a hash
per signature on hits, nothing chain-wide. Byron bootstrap witnesses are
ignored (their hash is not a Shelley credential). So **a swap counts once**
(the wallet signs the order; the batcher signs the fill), airdrops and
incoming payments count for nothing, and a **passive NFT sale** — a buyer
taking the wallet's listing — does not count, because the seller does not
sign it; the listing counted when it was made. Accepting an offer is signed
by the seller and counts as `nft_sale`.

**The allow-list** (86 contracts: 79 DEX, 7 marketplace) is built from
`mitos-dex-decode`'s venue table plus hashes vendored from
`theyexist/address-registry` (`registry.json` generated 2026-11-19, read
2026-11-29: Strica and Eternl registries plus the registry's authored
entries — MuesliSwap, Genius Yield, Spectrum, Splash, SundaeSwap, Minswap,
WingRiders, Axo, DexHunter, VyFi, CSWAP, SaturnSwap, snek.fun, jpg.store,
Wayup, Token Riot, NEWM). Source and selection rules:
`src/qualify/vendored.rs`.

**The lane.** A third lane beside `sieve-shallow` and `sieve-deep`, on its own
thread and queue, so flow-explorer is never queued behind it. It coalesces
the same way: wait 2 s, drain everything queued, and run ONE sweep across
every stake in it — reading back to the batch's longest window — capped at
`--qualifying-sweep-stakes` (default 500) distinct stakes, so a backlog
splits into several sweeps (whole jobs, in arrival order). Count-only: no
sender resolution, nothing written to the flows cache.

MEASURED on the box: a 180-day sweep took 2.2 s (plus the 2 s gather) — the
cost is the chunk read whatever the stake count, and it shares disk bandwidth
with the other two lanes.

⚠️ An unreadable market-ledger **fails** the job rather than counting without
marketplace events — a silent under-count is worse than an error.

Blind spots: a spend of a script output created before the window (a cancel
of an old order) is invisible unless the ledger has it, since an input is
only an outref; scripts named only in witnesses or reference inputs are not
read; a payment key that received nothing in the window (or only at an
enterprise address) is unknown, so its signatures count only alongside the
stake key's; script-payment wallets (native multisig, smart wallets) read as
unsigned unless the stake key signs; and someone else's key on an address
borrowing the wallet's stake credential would be taken as the wallet's.

## Downstream

`serve` also maintains the **chain-tail spool** (`tail.db`) that `token-ledger`
reads every 300 s for its volatile tip passes — the stretch between the
immutable snapshot and the live chain. That is a real coupling: if the spool
stops advancing, token-ledger's archives silently stop seeing new movements
while still reporting themselves healthy over the immutable range.

## Traps

- ⚠️ **A phase-2 failed transaction's outputs were never created.** The sieve
  skips them in both `extract_cred_hits` and `extract_sweep_hits` — the sweep
  matters more, because an invalid transaction *names* inputs it never
  consumed, so without the guard an owned UTxO reads as swept away while it is
  still sitting there.
- Cache eviction needs a `VACUUM`; see the sieve-bounds notes.
- `canonical` target resolution is shape-dependent — a handle, an address and
  a stake key do not resolve through the same path.
