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
