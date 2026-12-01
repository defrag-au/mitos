//! Event query building + keyset pagination.
//!
//! Order is `(slot ASC, rowid ASC)`. Slot alone isn't unique (bundles, busy
//! blocks); rowid is, and sqlite stores rowid as the implicit trailing
//! column of every secondary index, so this ORDER BY is served directly by
//! an index scan for fixed-prefix filters — no sort step. The walker is a
//! single append-only writer (`INSERT OR IGNORE`, no deletes), so a
//! `(slot, rowid)` position never moves.
//!
//! Caveat (by design): rowid order is global *insert* order, so a later
//! venue backfill can insert rows at slots an in-flight pagination already
//! passed. Pagination is a stream over the corpus as-of-passage; re-query
//! from `from_slot` for an authoritative read.

use anyhow::{Context, Result};
use market_ledger_wire::PriceBasis;
use rusqlite::Connection;
use rusqlite::types::Value;
use serde::Serialize;

/// Opaque-to-clients continuation point, encoded `"<slot>:<rowid>"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cursor {
    pub slot: u64,
    pub rowid: i64,
}

impl Cursor {
    pub fn encode(&self) -> String {
        format!("{}:{}", self.slot, self.rowid)
    }

    pub fn parse(s: &str) -> Option<Self> {
        let (slot, rowid) = s.split_once(':')?;
        let slot: u64 = slot.parse().ok()?;
        let rowid: i64 = rowid.parse().ok()?;
        if rowid < 0 {
            return None;
        }
        Some(Cursor { slot, rowid })
    }
}

/// Validated `/events` filter (parsing/validation happens in `handlers.rs`).
#[derive(Debug, Default)]
pub struct EventFilter {
    pub venue: Option<String>,
    pub policy: Option<String>,
    pub fingerprint: Option<String>,
    pub asset_name_hex: Option<String>,
    /// db-form kind strings (validated via `EventKind::from_db_str`).
    pub kinds: Vec<&'static str>,
    pub from_slot: Option<u64>,
    pub to_slot: Option<u64>,
    pub cursor: Option<Cursor>,
    /// Page size (already clamped).
    pub limit: u32,
}

/// Text-form ledger row, as stored. Serialized directly for the
/// `?format=json` debug path.
#[derive(Debug, Clone, Serialize)]
pub struct LedgerRow {
    pub rowid: i64,
    pub tx_hash: String,
    pub policy_id: String,
    pub asset_name_hex: String,
    pub kind: String,
    pub price_lovelace: Option<u64>,
    pub buyer_price_lovelace: Option<u64>,
    pub seller_stake: Option<String>,
    pub buyer_stake: Option<String>,
    pub marketplace: String,
    pub bundle_size: Option<u32>,
    pub output_index: Option<u32>,
    pub fee_waived: bool,
    pub slot: u64,
    pub block_height: Option<u64>,
    pub block_time: i64,
    pub venue: String,
}

/// The shared `WHERE` predicates (everything except the cursor keyset / order /
/// limit) — reused by the events page and the count aggregate. Each clause is
/// ` AND …`, appended after a `WHERE 1=1` anchor.
fn where_sql(f: &EventFilter) -> (String, Vec<Value>) {
    let mut sql = String::new();
    let mut params: Vec<Value> = Vec::new();

    if let Some(v) = &f.venue {
        sql.push_str(" AND venue = ?");
        params.push(v.clone().into());
    }
    if let Some(p) = &f.policy {
        sql.push_str(" AND policy_id = ?");
        params.push(p.clone().into());
    }
    if !f.kinds.is_empty() {
        let marks = vec!["?"; f.kinds.len()].join(",");
        sql.push_str(&format!(" AND kind IN ({marks})"));
        for k in &f.kinds {
            params.push(k.to_string().into());
        }
    }
    if let Some(fp) = &f.fingerprint {
        sql.push_str(" AND fingerprint = ?");
        params.push(fp.clone().into());
    }
    if let Some(n) = &f.asset_name_hex {
        sql.push_str(" AND asset_name_hex = ?");
        params.push(n.clone().into());
    }
    if let Some(s) = f.from_slot {
        sql.push_str(" AND slot >= ?");
        params.push((s as i64).into());
    }
    if let Some(s) = f.to_slot {
        sql.push_str(" AND slot <= ?");
        params.push((s as i64).into());
    }
    (sql, params)
}

fn events_sql(f: &EventFilter) -> (String, Vec<Value>) {
    let (where_clause, mut params) = where_sql(f);
    let mut sql = format!(
        "SELECT rowid, tx_hash, policy_id, asset_name_hex, kind, price_lovelace,
                buyer_price_lovelace, seller_stake, buyer_stake, marketplace,
                bundle_size, output_index, fee_waived, slot, block_height, block_time, venue
         FROM market_events WHERE 1=1{where_clause}"
    );

    if let Some(c) = f.cursor {
        // Row-value keyset comparison (sqlite ≥ 3.15; the bundled build is
        // far newer).
        sql.push_str(" AND (slot, rowid) > (?, ?)");
        params.push((c.slot as i64).into());
        params.push(c.rowid.into());
    }

    sql.push_str(" ORDER BY slot, rowid LIMIT ?");
    // limit+1: the extra row detects whether a next page exists.
    params.push((i64::from(f.limit) + 1).into());
    (sql, params)
}

/// Count **single-asset** fills matching the filter — the market-activity
/// measure used for period-over-period trends. Bundle members (one whole-bundle
/// sale stored as N rows) are excluded, mirroring the consumer's per-window
/// count, so a current-vs-prior comparison is like-for-like.
pub fn count_events(conn: &Connection, f: &EventFilter) -> Result<u64> {
    let (where_clause, params) = where_sql(f);
    let sql = format!(
        "SELECT COUNT(*) FROM market_events
         WHERE 1=1{where_clause} AND (bundle_size IS NULL OR bundle_size <= 1)"
    );
    let count: i64 = conn
        .query_row(&sql, rusqlite::params_from_iter(params), |r| r.get(0))
        .context("counting events")?;
    Ok(count as u64)
}

/// Run the filter; returns one page plus the cursor for the next (`None` =
/// end of results).
pub fn fetch_events(
    conn: &Connection,
    f: &EventFilter,
) -> Result<(Vec<LedgerRow>, Option<Cursor>)> {
    let (sql, params) = events_sql(f);
    let mut stmt = conn.prepare(&sql).context("preparing events query")?;
    let mapped = stmt.query_map(rusqlite::params_from_iter(params), |r| {
        Ok(LedgerRow {
            rowid: r.get(0)?,
            tx_hash: r.get(1)?,
            policy_id: r.get(2)?,
            asset_name_hex: r.get(3)?,
            kind: r.get(4)?,
            price_lovelace: r.get::<_, Option<i64>>(5)?.map(|v| v as u64),
            buyer_price_lovelace: r.get::<_, Option<i64>>(6)?.map(|v| v as u64),
            seller_stake: r.get(7)?,
            buyer_stake: r.get(8)?,
            marketplace: r.get(9)?,
            bundle_size: r.get::<_, Option<i64>>(10)?.map(|v| v as u32),
            output_index: r.get::<_, Option<i64>>(11)?.map(|v| v as u32),
            fee_waived: r.get::<_, i64>(12)? != 0,
            slot: r.get::<_, i64>(13)? as u64,
            block_height: r.get::<_, Option<i64>>(14)?.map(|v| v as u64),
            block_time: r.get(15)?,
            venue: r.get(16)?,
        })
    })?;

    let mut rows: Vec<LedgerRow> = Vec::new();
    for row in mapped {
        rows.push(row?);
    }

    let next = if rows.len() > f.limit as usize {
        rows.pop();
        rows.last().map(|last| Cursor {
            slot: last.slot,
            rowid: last.rowid,
        })
    } else {
        None
    };
    Ok((rows, next))
}

/// Current listings for a policy (optional venue filter), cheapest-first
/// (unpriced last), capped at `limit`. Returns the rows + the true total count
/// (so a consumer can tell a page truncated). No cursor pagination yet —
/// per-policy listing counts sit well under a generous limit.
/// One page of the WHOLE listings projection, keyset-paged by its primary key.
///
/// `fetch_listings` answers "what is listed for this policy", which is the
/// question a collection page asks. This answers "what is listed, everywhere",
/// which is the question a RECONCILER asks — and it cannot be served by
/// looping the per-policy query, because that needs a policy list nobody holds.
///
/// Keyset, not `OFFSET`: the projection has a quarter of a million rows and
/// deep offsets degrade linearly, which is what made the equivalent Koios scan
/// unusable at ~60s per thousand rows. `(policy_id, asset_name_hex)` is the
/// primary key, so each page is an index seek.
///
/// The caller passes the last row it saw; `None` starts from the beginning.
pub fn scan_listings(
    conn: &Connection,
    venue: Option<&str>,
    after: Option<(&str, &str)>,
    limit: u32,
) -> Result<Vec<crate::store::Listing>> {
    let mut filter = String::from("WHERE 1=1");
    let mut params: Vec<Value> = Vec::new();
    if let Some(v) = venue {
        filter.push_str(" AND venue = ?");
        params.push(v.to_string().into());
    }
    if let Some((policy, asset)) = after {
        filter.push_str(" AND (policy_id, asset_name_hex) > (?, ?)");
        params.push(policy.to_string().into());
        params.push(asset.to_string().into());
    }

    let sql = format!(
        "SELECT policy_id, asset_name_hex, venue, price_lovelace, seller_stake,
                tx_hash, output_index, listed_slot, listed_time
         FROM listings {filter}
         ORDER BY policy_id, asset_name_hex
         LIMIT ?"
    );
    params.push((limit as i64).into());
    let mut stmt = conn.prepare(&sql).context("preparing listings scan")?;
    let rows = stmt
        .query_map(rusqlite::params_from_iter(params), |r| {
            Ok(crate::store::Listing {
                policy_id: r.get(0)?,
                asset_name_hex: r.get(1)?,
                venue: r.get(2)?,
                price_lovelace: r.get::<_, Option<i64>>(3)?.map(|v| v as u64),
                seller_stake: r.get(4)?,
                tx_hash: r.get(5)?,
                output_index: r.get::<_, i64>(6)? as u32,
                listed_slot: r.get::<_, i64>(7)? as u64,
                listed_time: r.get(8)?,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

/// One policy's market activity, as [`fetch_activity`] reads it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ActivityLine {
    pub policy_id: String,
    /// The newest settling fill inside the widest window.
    pub last_fill_slot: u64,
    /// `(sold, offer_accepted, collection_offer_accepted)` per window, in the
    /// order the cutoffs were given.
    pub windows: Vec<(u32, u32, u32)>,
    /// Current live listings, and the lowest priced ask among them.
    pub listed: u32,
    pub floor_lovelace: Option<u64>,
}

/// The three kinds that settle a trade: what "activity" counts.
const SETTLING: [&str; 3] = ["sold", "offer_accepted", "collection_offer_accepted"];

/// Every policy with a settling fill at or after the OLDEST of `cutoff_slots`,
/// with its fills counted from each cutoff and its live listings beside them.
/// Ordered by policy.
///
/// `cutoff_slots` are window starts, one per window; the oldest decides who is
/// in the answer. A policy with nothing in that window is absent, which is the
/// answer to "has this traded lately" — so a caller must not read absence as
/// "unknown".
///
/// Rows are counted as stored, bundle members included, so the counts equal
/// what paging `/events` for these kinds over the same slots returns. (`/count`
/// excludes bundle members; this is deliberately the other convention, because
/// the consumer it replaces counted pages.)
///
/// One pass over `idx_me_policy_kind_slot`, which covers every column read, so
/// the cost is the index's size and not the table's. That is still the whole
/// index: call it on a timer, not per page view.
pub fn fetch_activity(conn: &Connection, cutoff_slots: &[u64]) -> Result<Vec<ActivityLine>> {
    let Some(oldest) = cutoff_slots.iter().copied().min() else {
        return Ok(Vec::new());
    };
    // One SUM per (window, kind), in window order then SETTLING order.
    let mut sums = String::new();
    let mut params: Vec<Value> = Vec::new();
    for cutoff in cutoff_slots {
        for kind in SETTLING {
            sums.push_str(", SUM(kind = ? AND slot >= ?)");
            params.push(kind.to_string().into());
            params.push((*cutoff as i64).into());
        }
    }
    let marks = vec!["?"; SETTLING.len()].join(",");
    let sql = format!(
        "SELECT policy_id, MAX(slot){sums}
         FROM market_events
         WHERE kind IN ({marks}) AND slot >= ?
         GROUP BY policy_id
         ORDER BY policy_id"
    );
    for kind in SETTLING {
        params.push(kind.to_string().into());
    }
    params.push((oldest as i64).into());

    let mut stmt = conn.prepare(&sql).context("preparing activity query")?;
    let mut lines: Vec<ActivityLine> = stmt
        .query_map(rusqlite::params_from_iter(params), |r| {
            let mut windows = Vec::with_capacity(cutoff_slots.len());
            for w in 0..cutoff_slots.len() {
                let at = 2 + w * SETTLING.len();
                windows.push((
                    r.get::<_, i64>(at)? as u32,
                    r.get::<_, i64>(at + 1)? as u32,
                    r.get::<_, i64>(at + 2)? as u32,
                ));
            }
            Ok(ActivityLine {
                policy_id: r.get(0)?,
                last_fill_slot: r.get::<_, i64>(1)? as u64,
                windows,
                listed: 0,
                floor_lovelace: None,
            })
        })
        .context("running activity query")?
        .collect::<rusqlite::Result<_>>()
        .context("reading activity rows")?;

    // The book beside the fills: one grouped pass over the listings
    // projection, merged by policy (both sides are ordered by it).
    let mut book = conn
        .prepare(
            "SELECT policy_id, COUNT(*), MIN(price_lovelace)
             FROM listings GROUP BY policy_id ORDER BY policy_id",
        )
        .context("preparing activity listings query")?;
    let book = book
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)? as u32,
                r.get::<_, Option<i64>>(2)?.map(|p| p as u64),
            ))
        })
        .context("running activity listings query")?
        .collect::<rusqlite::Result<Vec<_>>>()
        .context("reading activity listings")?;
    let mut book = book.into_iter().peekable();
    for line in &mut lines {
        while book
            .peek()
            .is_some_and(|(policy, ..)| *policy < line.policy_id)
        {
            book.next();
        }
        if let Some((_, listed, floor)) = book.next_if(|(policy, ..)| *policy == line.policy_id) {
            line.listed = listed;
            line.floor_lovelace = floor;
        }
    }
    Ok(lines)
}

/// One policy's floor now and the highest it stood in a window, as [`fetch_floor_peaks`] reads
/// it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FloorPeakLine {
    pub policy_id: String,
    /// The lowest priced ask now.
    pub floor_lovelace: Option<u64>,
    /// The highest the floor stood at any slot from the window's start to now.
    pub peak_lovelace: Option<u64>,
    /// Current live listings, priced or not.
    pub listed: u32,
    /// Listings that left the book in the window whose ask could not be read back — a delisting
    /// with no listing row before it. Each is missing from the replay from the moment it left
    /// backwards, so a peak with any is an upper bound rather than exact. For the debug body:
    /// it is how a reader judges a peak they doubt.
    pub unresolved: u32,
}

/// The kinds that change what an asset asks: the events a floor is replayed from.
const BOOK_KINDS: [&str; 4] = ["listed", "price_change", "delisted", "sold"];

/// Every policy with something listed now, or whose book moved at or after `from_slot`, with
/// its floor now and the highest that floor stood since. Ordered by policy.
///
/// See [`super::floors`] for why this is a replay backwards from the live book. What it reads:
///
/// - the window's book events, newest first — one scan of the window;
/// - for each policy they touch, its priced listings now;
/// - for an asset that left the book or was repriced, what it asked before: from an earlier
///   event in the window when there is one, else its last listing or price change before the
///   window, by fingerprint.
///
/// A policy the window did not touch peaked where it stands, and costs one grouped pass over
/// the listings projection for all of them together.
///
/// Every price is put in `basis` as it is read, a listing or an event at a time by its own
/// venue ([`floors::priced`]), so the floors and peaks that come out are in it throughout.
pub fn fetch_floor_peaks(
    conn: &Connection,
    from_slot: u64,
    basis: PriceBasis,
) -> Result<Vec<FloorPeakLine>> {
    use std::collections::{BTreeMap, HashMap};

    use super::floors::{self, Undo};
    let priced = |venue: &str, ask: i64| floors::priced(basis, venue, ask as u64);

    struct Row {
        rowid: i64,
        asset: String,
        fingerprint: Option<String>,
        kind: String,
        price: Option<u64>,
        slot: u64,
    }

    // The window's events, newest first, by policy.
    let marks = vec!["?"; BOOK_KINDS.len()].join(",");
    let mut params: Vec<Value> = BOOK_KINDS.iter().map(|k| k.to_string().into()).collect();
    params.push((from_slot as i64).into());
    let mut stmt = conn
        .prepare(&format!(
            "SELECT rowid, policy_id, asset_name_hex, fingerprint, kind, price_lovelace, slot,
                    venue
             FROM market_events
             WHERE kind IN ({marks}) AND slot >= ?
             ORDER BY slot DESC, rowid DESC"
        ))
        .context("preparing floor events query")?;
    let mut by_policy: BTreeMap<String, Vec<Row>> = BTreeMap::new();
    let rows = stmt
        .query_map(rusqlite::params_from_iter(params), |r| {
            let venue: String = r.get(7)?;
            Ok((
                r.get::<_, String>(1)?,
                Row {
                    rowid: r.get(0)?,
                    asset: r.get(2)?,
                    fingerprint: r.get(3)?,
                    kind: r.get(4)?,
                    price: r.get::<_, Option<i64>>(5)?.map(|p| priced(&venue, p)),
                    slot: r.get::<_, i64>(6)? as u64,
                },
            ))
        })
        .context("running floor events query")?;
    for row in rows {
        let (policy, row) = row.context("reading a floor event")?;
        by_policy.entry(policy).or_default().push(row);
    }

    let mut book_stmt = conn
        .prepare(
            "SELECT asset_name_hex, price_lovelace, venue FROM listings
             WHERE policy_id = ? AND price_lovelace IS NOT NULL",
        )
        .context("preparing floor book query")?;
    // What an asset asked before the window: its newest listing or price change older than it.
    let mut before_stmt = conn
        .prepare(
            "SELECT price_lovelace, venue FROM market_events
             WHERE fingerprint = ? AND slot < ?
               AND kind IN ('listed', 'price_change') AND price_lovelace IS NOT NULL
             ORDER BY slot DESC, rowid DESC LIMIT 1",
        )
        .context("preparing floor lookback query")?;

    let mut peaks: BTreeMap<String, (Option<u64>, u32)> = BTreeMap::new();
    for (policy, events) in &by_policy {
        let book: HashMap<String, u64> = book_stmt
            .query_map([policy], |r| {
                let venue: String = r.get(2)?;
                Ok((r.get::<_, String>(0)?, priced(&venue, r.get::<_, i64>(1)?)))
            })
            .context("running floor book query")?
            .collect::<rusqlite::Result<_>>()
            .context("reading a book")?;

        let mut unresolved = 0u32;
        let mut undos = Vec::with_capacity(events.len());
        for (i, event) in events.iter().enumerate() {
            let before = match event.kind.as_str() {
                // The listing being made: before it, the asset was not listed.
                "listed" => None,
                // Repriced, taken down or sold: before it, the asset asked what its last
                // listing or price change said. `events` is newest first, so that is the next
                // such row for the asset further along — or, failing one in the window, the
                // newest before it.
                _ => {
                    let in_window = events[i + 1..]
                        .iter()
                        .find(|older| {
                            older.asset == event.asset
                                && matches!(older.kind.as_str(), "listed" | "price_change")
                        })
                        .and_then(|older| older.price);
                    let asked = match (in_window, &event.fingerprint) {
                        (Some(price), _) => Some(price),
                        (None, Some(fingerprint)) => before_stmt
                            .query_row(rusqlite::params![fingerprint, from_slot as i64], |r| {
                                let venue: String = r.get(1)?;
                                Ok(priced(&venue, r.get::<_, i64>(0)?))
                            })
                            .map(Some)
                            .or_else(|e| match e {
                                rusqlite::Error::QueryReturnedNoRows => Ok(None),
                                other => Err(other),
                            })
                            .context("running floor lookback query")?,
                        (None, None) => None,
                    };
                    // A sale's own price is the ask it was bought at, when no listing row
                    // says so.
                    let asked = match (asked, event.kind.as_str()) {
                        (None, "sold") => event.price,
                        (asked, _) => asked,
                    };
                    if asked.is_none() {
                        unresolved += 1;
                    }
                    asked
                }
            };
            undos.push(Undo {
                slot: event.slot,
                asset: event.asset.clone(),
                before,
            });
        }
        // Newest first by slot then rowid, which is the order the rows came in.
        debug_assert!(
            events
                .windows(2)
                .all(|pair| { (pair[0].slot, pair[0].rowid) >= (pair[1].slot, pair[1].rowid) })
        );
        peaks.insert(policy.clone(), (floors::peak(&book, &undos), unresolved));
    }

    // Every policy's book now, in one pass; a policy the window did not touch peaked there.
    let mut lines: BTreeMap<String, FloorPeakLine> = BTreeMap::new();
    // A venue at a time, since a venue prices its own way: within one, the lowest ask is the
    // cheapest to buy, so its floor is its lowest ask priced; across them, the least of those.
    let mut now_stmt = conn
        .prepare(
            "SELECT policy_id, venue, COUNT(*), MIN(price_lovelace) FROM listings
             GROUP BY policy_id, venue",
        )
        .context("preparing floors query")?;
    let now = now_stmt
        .query_map([], |r| {
            let venue: String = r.get(1)?;
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(2)? as u32,
                r.get::<_, Option<i64>>(3)?.map(|p| priced(&venue, p)),
            ))
        })
        .context("running floors query")?;
    for row in now {
        let (policy_id, listed, floor) = row.context("reading a floor")?;
        let line = lines
            .entry(policy_id.clone())
            .or_insert_with(|| FloorPeakLine {
                policy_id,
                floor_lovelace: None,
                peak_lovelace: None,
                listed: 0,
                unresolved: 0,
            });
        line.listed += listed;
        line.floor_lovelace = match (line.floor_lovelace, floor) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        line.peak_lovelace = line.floor_lovelace;
    }
    for (policy_id, (peak, unresolved)) in peaks {
        let line = lines
            .entry(policy_id.clone())
            .or_insert_with(|| FloorPeakLine {
                policy_id,
                floor_lovelace: None,
                peak_lovelace: None,
                listed: 0,
                unresolved: 0,
            });
        // The replay starts from the floor now, so its peak is never under it; the `max` is
        // for a book whose only listings are unpriced, where the replay saw none.
        line.peak_lovelace = peak.max(line.floor_lovelace);
        line.unresolved = unresolved;
    }
    Ok(lines.into_values().collect())
}

pub fn fetch_listings(
    conn: &Connection,
    policy: &str,
    venue: Option<&str>,
    limit: u32,
) -> Result<(Vec<crate::store::Listing>, u64)> {
    let mut filter = String::from("WHERE policy_id = ?");
    let mut params: Vec<Value> = vec![policy.to_string().into()];
    if let Some(v) = venue {
        filter.push_str(" AND venue = ?");
        params.push(v.to_string().into());
    }

    let count: i64 = conn.query_row(
        &format!("SELECT COUNT(*) FROM listings {filter}"),
        rusqlite::params_from_iter(params.iter().cloned()),
        |r| r.get(0),
    )?;

    let sql = format!(
        "SELECT policy_id, asset_name_hex, venue, price_lovelace, seller_stake,
                tx_hash, output_index, listed_slot, listed_time
         FROM listings {filter}
         ORDER BY price_lovelace IS NULL, price_lovelace ASC, asset_name_hex ASC
         LIMIT ?"
    );
    params.push((limit as i64).into());
    let mut stmt = conn.prepare(&sql).context("preparing listings query")?;
    let mapped = stmt.query_map(rusqlite::params_from_iter(params), |r| {
        Ok(crate::store::Listing {
            policy_id: r.get(0)?,
            asset_name_hex: r.get(1)?,
            venue: r.get(2)?,
            price_lovelace: r.get::<_, Option<i64>>(3)?.map(|v| v as u64),
            seller_stake: r.get(4)?,
            tx_hash: r.get(5)?,
            output_index: r.get::<_, i64>(6)? as u32,
            listed_slot: r.get::<_, i64>(7)? as u64,
            listed_time: r.get(8)?,
        })
    })?;
    let mut rows = Vec::new();
    for row in mapped {
        rows.push(row?);
    }
    Ok((rows, count as u64))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store;

    /// In-memory ledger with the real schema and a small fixture corpus:
    /// policy A (jpg) has 4 events incl. two rows sharing slot 100 (bundle),
    /// policy B (wayup) has 2.
    fn fixture_conn() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(store::SCHEMA).unwrap();
        let rows: &[(&str, &str, &str, &str, u64, &str)] = &[
            // (tx_hash, policy, name_hex, kind, slot, venue)
            ("t1", "aaa", "01", "listed", 90, "jpg"),
            ("t2", "aaa", "01", "sold", 100, "jpg"),
            ("t2", "aaa", "02", "sold", 100, "jpg"), // same slot, same tx (bundle)
            ("t3", "aaa", "01", "delisted", 120, "jpg"),
            ("t4", "bbb", "01", "listed", 95, "wayup"),
            ("t5", "bbb", "01", "sold", 130, "wayup"),
        ];
        for (tx, policy, name, kind, slot, venue) in rows {
            conn.execute(
                "INSERT INTO market_events (tx_hash, policy_id, asset_name_hex, fingerprint,
                    kind, marketplace, fee_waived, slot, block_time, source, venue)
                 VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, 'walk', ?)",
                rusqlite::params![
                    tx,
                    policy,
                    name,
                    format!("asset1{policy}{name}"),
                    kind,
                    "jpg.store",
                    *slot as i64,
                    *slot as i64 * 10,
                    venue
                ],
            )
            .unwrap();
        }
        conn
    }

    fn all(filter: EventFilter, conn: &Connection) -> Vec<String> {
        let (rows, next) = fetch_events(conn, &filter).unwrap();
        assert!(next.is_none());
        rows.iter()
            .map(|r| format!("{}/{}/{}", r.tx_hash, r.asset_name_hex, r.kind))
            .collect()
    }

    #[test]
    fn cursor_round_trip_and_rejects() {
        let c = Cursor {
            slot: 142_837_465,
            rowid: 9_912_034,
        };
        assert_eq!(Cursor::parse(&c.encode()), Some(c));
        for bad in ["", "abc", "1:2:3", "1:-2", ":", "5:", ":5"] {
            assert_eq!(Cursor::parse(bad), None, "should reject {bad:?}");
        }
    }

    #[test]
    fn filters_hit_expected_rows_in_order() {
        let conn = fixture_conn();
        let base = || EventFilter {
            limit: 100,
            ..Default::default()
        };

        // Policy + single kind.
        let f = EventFilter {
            policy: Some("aaa".into()),
            kinds: vec!["sold"],
            ..base()
        };
        assert_eq!(all(f, &conn), ["t2/01/sold", "t2/02/sold"]);

        // Venue filter.
        let f = EventFilter {
            venue: Some("wayup".into()),
            ..base()
        };
        assert_eq!(all(f, &conn), ["t4/01/listed", "t5/01/sold"]);

        // Multi-kind + slot window.
        let f = EventFilter {
            kinds: vec!["listed", "sold"],
            from_slot: Some(95),
            to_slot: Some(120),
            ..base()
        };
        assert_eq!(all(f, &conn), ["t4/01/listed", "t2/01/sold", "t2/02/sold"]);

        // Fingerprint addressing.
        let f = EventFilter {
            fingerprint: Some("asset1aaa02".into()),
            ..base()
        };
        assert_eq!(all(f, &conn), ["t2/02/sold"]);

        // Policy + name addressing.
        let f = EventFilter {
            policy: Some("bbb".into()),
            asset_name_hex: Some("01".into()),
            ..base()
        };
        assert_eq!(all(f, &conn), ["t4/01/listed", "t5/01/sold"]);
    }

    /// The fixture, with fills of every settling kind for a third policy and
    /// a book for two of the three.
    fn activity_conn() -> Connection {
        let conn = fixture_conn();
        let fills: &[(&str, &str, &str, &str, u64)] = &[
            ("t6", "ccc", "01", "offer_accepted", 105),
            ("t7", "ccc", "02", "collection_offer_accepted", 125),
            ("t8", "ccc", "03", "collection_offer_accepted", 126),
            // Not fills: they must not make a policy active.
            ("t9", "ddd", "01", "listed", 128),
            ("t9", "ddd", "01", "offer_created", 129),
        ];
        for (tx, policy, name, kind, slot) in fills {
            conn.execute(
                "INSERT INTO market_events (tx_hash, policy_id, asset_name_hex, fingerprint,
                    kind, marketplace, fee_waived, slot, block_time, source, venue)
                 VALUES (?, ?, ?, ?, ?, 'jpg.store', 0, ?, ?, 'walk', 'jpg')",
                rusqlite::params![
                    tx,
                    policy,
                    name,
                    format!("asset1{policy}{name}"),
                    kind,
                    *slot as i64,
                    *slot as i64 * 10
                ],
            )
            .unwrap();
        }
        let book: &[(&str, &str, Option<i64>)] = &[
            ("aaa", "01", Some(90)),
            ("aaa", "02", Some(40)),
            ("aaa", "03", None),
            ("ddd", "01", Some(5)),
        ];
        for (policy, name, price) in book {
            conn.execute(
                "INSERT INTO listings (policy_id, asset_name_hex, venue, price_lovelace,
                    seller_stake, tx_hash, output_index, listed_slot, listed_time)
                 VALUES (?, ?, 'jpg', ?, NULL, 'tx', 0, 1, 10)",
                rusqlite::params![policy, name, price],
            )
            .unwrap();
        }
        conn
    }

    #[test]
    fn activity_counts_fills_per_window_and_carries_the_book() {
        let conn = activity_conn();
        // Two windows: from slot 120, and from slot 100.
        let lines = fetch_activity(&conn, &[120, 100]).unwrap();
        let line = |policy: &str,
                    last_fill_slot: u64,
                    windows: [(u32, u32, u32); 2],
                    listed: u32,
                    floor_lovelace: Option<u64>| ActivityLine {
            policy_id: policy.to_string(),
            last_fill_slot,
            windows: windows.to_vec(),
            listed,
            floor_lovelace,
        };
        assert_eq!(
            lines,
            [
                // Both sold rows are at slot 100: in the wide window only. A
                // bundle's members each count. Three listed, the cheapest
                // priced one the floor.
                line("aaa", 100, [(0, 0, 0), (2, 0, 0)], 3, Some(40)),
                // One sale, in both windows; nothing listed.
                line("bbb", 130, [(1, 0, 0), (1, 0, 0)], 0, None),
                // An accepted offer at 105 and two filled collection offers
                // after 120.
                line("ccc", 126, [(0, 0, 2), (0, 1, 2)], 0, None),
            ],
            "ddd listed and took an offer but never traded: it is not in the answer"
        );
    }

    #[test]
    fn activity_leaves_out_what_did_not_trade_in_the_widest_window() {
        let conn = activity_conn();
        let lines = fetch_activity(&conn, &[127]).unwrap();
        let policies: Vec<&str> = lines.iter().map(|l| l.policy_id.as_str()).collect();
        assert_eq!(policies, ["bbb"], "only bbb sold at or after slot 127");
        assert!(fetch_activity(&conn, &[]).unwrap().is_empty());
    }

    /// A book with a history: what `fetch_floor_peaks` replays.
    ///
    /// ```text
    /// policy eee   slot  40  e1 listed at 60        (before the window)
    ///              slot  50  e2 listed at 45        (before the window)
    ///              slot 110  e3 listed at 12        a dump
    ///              slot 120  e3 sold at 12          the dump is swept
    ///              slot 130  e2 price_change to 30
    ///              slot 140  e2 delisted
    ///              slot 150  e4 listed at 20
    ///   now: e1 at 60, e4 at 20                     floor 20
    ///
    /// policy fff   nothing in the window; one listing, at 80
    /// ```
    fn floors_conn() -> Connection {
        /// `(tx_hash, policy, name_hex, kind, price, slot)`.
        type BookEvent = (
            &'static str,
            &'static str,
            &'static str,
            &'static str,
            Option<i64>,
            u64,
        );
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(store::SCHEMA).unwrap();
        let events: &[BookEvent] = &[
            ("x1", "eee", "e1", "listed", Some(60), 40),
            ("x2", "eee", "e2", "listed", Some(45), 50),
            ("x3", "eee", "e3", "listed", Some(12), 110),
            ("x4", "eee", "e3", "sold", Some(12), 120),
            ("x5", "eee", "e2", "price_change", Some(30), 130),
            ("x6", "eee", "e2", "delisted", None, 140),
            ("x7", "eee", "e4", "listed", Some(20), 150),
            // Not a book event: an offer changes nobody's ask.
            ("x8", "eee", "e1", "offer_created", Some(5), 145),
        ];
        for (tx, policy, name, kind, price, slot) in events {
            conn.execute(
                "INSERT INTO market_events (tx_hash, policy_id, asset_name_hex, fingerprint,
                    kind, price_lovelace, marketplace, fee_waived, slot, block_time, source, venue)
                 VALUES (?, ?, ?, ?, ?, ?, 'wayup', 0, ?, ?, 'walk', 'wayup')",
                rusqlite::params![
                    tx,
                    policy,
                    name,
                    format!("asset1{policy}{name}"),
                    kind,
                    price,
                    *slot as i64,
                    *slot as i64 * 10
                ],
            )
            .unwrap();
        }
        let book: &[(&str, &str, Option<i64>)] = &[
            ("eee", "e1", Some(60)),
            ("eee", "e4", Some(20)),
            ("fff", "f1", Some(80)),
            ("fff", "f2", None),
        ];
        for (policy, name, price) in book {
            conn.execute(
                "INSERT INTO listings (policy_id, asset_name_hex, venue, price_lovelace,
                    seller_stake, tx_hash, output_index, listed_slot, listed_time)
                 VALUES (?, ?, 'wayup', ?, NULL, 'tx', 0, 1, 10)",
                rusqlite::params![policy, name, price],
            )
            .unwrap();
        }
        conn
    }

    fn peak_of(lines: &[FloorPeakLine], policy: &str) -> (Option<u64>, Option<u64>, u32, u32) {
        let line = lines
            .iter()
            .find(|l| l.policy_id == policy)
            .unwrap_or_else(|| panic!("no line for {policy}"));
        (
            line.floor_lovelace,
            line.peak_lovelace,
            line.listed,
            line.unresolved,
        )
    }

    #[test]
    fn a_floor_peak_is_replayed_from_the_window_and_what_came_before_it() {
        let conn = floors_conn();
        // The window opens at slot 100. Replayed backwards from a floor of 20:
        //   before 150 (e4 listed)        book e1 60                    floor 60
        //   before 140 (e2 delisted)      e2 back at 30, from slot 130  floor 30
        //   before 130 (e2 repriced)      e2 back at 45, from slot 50   floor 45
        //   before 120 (e3 sold)          e3 back at 12                 floor 12
        //   before 110 (e3 listed)        e3 gone                       floor 45
        // The highest of those is 60: the few slots when only e1 was listed.
        let lines = fetch_floor_peaks(&conn, 100, PriceBasis::Ask).unwrap();
        assert_eq!(peak_of(&lines, "eee"), (Some(20), Some(60), 2, 0));
        // Untouched in the window: it peaked where it stands. Its unpriced listing is counted
        // as listed and is no part of a floor.
        assert_eq!(peak_of(&lines, "fff"), (Some(80), Some(80), 2, 0));
        let policies: Vec<&str> = lines.iter().map(|l| l.policy_id.as_str()).collect();
        assert_eq!(policies, ["eee", "fff"]);
    }

    #[test]
    fn floors_in_buyer_prices_are_priced_a_listing_at_a_time_by_venue() {
        const ADA: i64 = 1_000_000;
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(store::SCHEMA).unwrap();
        // Now: Wayup asks 39 (a buyer pays 40) and jpg.store asks 39.5 (a buyer pays 39.5).
        // By ask the floor is Wayup's 39; to buy, it is jpg.store's 39.5.
        for (name, venue, price) in [("w1", "wayup", 39 * ADA), ("j1", "jpg", 39 * ADA + ADA / 2)] {
            conn.execute(
                "INSERT INTO listings (policy_id, asset_name_hex, venue, price_lovelace,
                    seller_stake, tx_hash, output_index, listed_slot, listed_time)
                 VALUES ('ggg', ?, ?, ?, NULL, 'tx', 0, 1, 10)",
                rusqlite::params![name, venue, price],
            )
            .unwrap();
        }
        // In the window jpg.store's listing was made, at slot 150: before it the book was
        // Wayup's alone, asking 39 and shown at 40.
        conn.execute(
            "INSERT INTO market_events (tx_hash, policy_id, asset_name_hex, fingerprint,
                kind, price_lovelace, marketplace, fee_waived, slot, block_time, source, venue)
             VALUES ('y1', 'ggg', 'j1', 'asset1gggj1', 'listed', ?, 'jpg.store', 0, 150, 1500,
                'walk', 'jpg')",
            [39 * ADA + ADA / 2],
        )
        .unwrap();

        let ada = |n: i64| Some(n as u64);
        let asks = fetch_floor_peaks(&conn, 100, PriceBasis::Ask).unwrap();
        assert_eq!(
            peak_of(&asks, "ggg"),
            (ada(39 * ADA), ada(39 * ADA), 2, 0),
            "by ask it never reached 40"
        );
        let buyer = fetch_floor_peaks(&conn, 100, PriceBasis::Buyer).unwrap();
        assert_eq!(
            peak_of(&buyer, "ggg"),
            (ada(39 * ADA + ADA / 2), ada(40 * ADA), 2, 0),
            "to a buyer it stood at 40, and is 39.5 now"
        );
    }

    #[test]
    fn a_narrower_window_sees_only_what_happened_in_it() {
        let conn = floors_conn();
        // From slot 145: only e4's listing at 150 is in the window. Before it the book was e1
        // alone — e2 had already been delisted — so the floor stood at 60.
        let lines = fetch_floor_peaks(&conn, 145, PriceBasis::Ask).unwrap();
        assert_eq!(peak_of(&lines, "eee"), (Some(20), Some(60), 2, 0));
        // From slot 151: nothing happened, and the floor is the peak.
        let lines = fetch_floor_peaks(&conn, 151, PriceBasis::Ask).unwrap();
        assert_eq!(peak_of(&lines, "eee"), (Some(20), Some(20), 2, 0));
    }

    #[test]
    fn a_delisting_with_no_listing_behind_it_is_counted_as_unresolved() {
        let conn = floors_conn();
        conn.execute(
            "INSERT INTO market_events (tx_hash, policy_id, asset_name_hex, fingerprint,
                kind, marketplace, fee_waived, slot, block_time, source, venue)
             VALUES ('x9', 'fff', 'ghost', 'asset1fffghost', 'delisted', 'wayup', 0, 160, 1600,
                'walk', 'wayup')",
            [],
        )
        .unwrap();
        let lines = fetch_floor_peaks(&conn, 100, PriceBasis::Ask).unwrap();
        // What `ghost` asked is not known, so it cannot be put back: the peak stands at what
        // is known, and says one listing is missing from the replay.
        assert_eq!(peak_of(&lines, "fff"), (Some(80), Some(80), 2, 1));
    }

    #[test]
    fn count_matches_filter_and_excludes_bundles() {
        let conn = fixture_conn();
        let sold_aaa = EventFilter {
            policy: Some("aaa".into()),
            kinds: vec!["sold"],
            limit: 100,
            ..Default::default()
        };
        // Two single-asset sold rows for policy aaa.
        assert_eq!(count_events(&conn, &sold_aaa).unwrap(), 2);

        // A bundle sale (bundle_size = 3) is one whole-bundle trade stored per
        // member — it must NOT inflate the single-asset count.
        conn.execute(
            "INSERT INTO market_events (tx_hash, policy_id, asset_name_hex, kind,
                marketplace, bundle_size, fee_waived, slot, block_time, source, venue)
             VALUES ('tb', 'aaa', '09', 'sold', 'jpg.store', 3, 0, 101, 1010, 'walk', 'jpg')",
            [],
        )
        .unwrap();
        assert_eq!(
            count_events(&conn, &sold_aaa).unwrap(),
            2,
            "bundle member excluded from the count"
        );
    }

    #[test]
    fn pagination_yields_every_row_exactly_once() {
        let conn = fixture_conn();
        let mut seen = Vec::new();
        let mut cursor = None;
        loop {
            let f = EventFilter {
                limit: 2,
                cursor,
                ..Default::default()
            };
            let (rows, next) = fetch_events(&conn, &f).unwrap();
            assert!(rows.len() <= 2);
            seen.extend(
                rows.iter()
                    .map(|r| format!("{}/{}/{}", r.tx_hash, r.asset_name_hex, r.kind)),
            );
            match next {
                Some(c) => cursor = Some(c),
                None => break,
            }
        }
        // All 6 rows, slot order, bundle rows split across pages without loss.
        assert_eq!(
            seen,
            [
                "t1/01/listed",
                "t4/01/listed",
                "t2/01/sold",
                "t2/02/sold",
                "t3/01/delisted",
                "t5/01/sold"
            ]
        );
    }

    #[test]
    fn exact_page_boundary_has_no_phantom_next() {
        let conn = fixture_conn();
        // Exactly 2 sold rows for policy aaa with limit 2 → next must be None.
        let f = EventFilter {
            policy: Some("aaa".into()),
            kinds: vec!["sold"],
            limit: 2,
            ..Default::default()
        };
        let (rows, next) = fetch_events(&conn, &f).unwrap();
        assert_eq!(rows.len(), 2);
        assert!(next.is_none());
    }

    /// Guards against regressions to a full table scan: the policy+kind
    /// query must ride idx_me_policy_kind_slot.
    #[test]
    fn policy_kind_query_uses_index() {
        let conn = fixture_conn();
        let f = EventFilter {
            policy: Some("aaa".into()),
            kinds: vec!["sold"],
            limit: 10,
            ..Default::default()
        };
        let (sql, params) = events_sql(&f);
        let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let plan: Vec<String> = stmt
            .query_map(rusqlite::params_from_iter(params), |r| {
                r.get::<_, String>(3)
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        let plan = plan.join(" | ");
        assert!(
            plan.contains("idx_me_policy_kind_slot"),
            "expected index scan, got: {plan}"
        );
    }
}
