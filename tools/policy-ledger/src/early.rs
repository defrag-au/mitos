//! `policy-ledger policy minted-between` — the collections that first minted inside a span of
//! chunks, and how much of each was minted there.
//!
//! Asked for the lucky dip's "OG mints" (2026-11-30): which collections minted in the first 100
//! days of native tokens on Cardano. The index answers it without a walk: a policy's run says
//! where its first event is, and its records say where every asset's first mint is.
//!
//! One line a collection, tab-separated, on stdout; the totals on stderr.
//!
//! - **A collection** is a policy the catalogue classified as one. A policy that minted in the
//!   span and is not in the catalogue — a fungible token, spam, something unclassifiable — is
//!   counted and not listed.
//! - **`in_span` / `after`** are distinct assets by where each was *first* minted. A policy that
//!   never locked can mint a new asset today, so "the policy is old" is not "the asset is old":
//!   `after > 0` is a policy that kept minting, and a consumer that means the early assets must
//!   judge assets, not the policy.
//!
//! ⚠️ Prefixes collide (8 bytes of 28): two policies sharing a prefix would share a run. The
//! catalogue is keyed by the whole policy, so a collision shows as two lines with one run's
//! numbers — rare enough to read by eye, and said here so nobody trusts it blind.

use std::collections::BTreeMap;
use std::path::PathBuf;

use anyhow::{Context, Result};
use policy_index::{Base, base_path, policy_prefix};

/// Mainnet immutable-DB chunk size in slots, as `floor.rs` restates it.
const CHUNK_SLOTS: u64 = 21_600;
/// Shelley's first slot and its unix time: a slot a second since.
const SHELLEY_SLOT: u64 = 4_492_800;
const SHELLEY_UNIX: u64 = 1_596_059_091;

#[derive(clap::Args, Debug)]
pub struct MintedBetweenArgs {
    /// The policy index root (`<dir>/policy/base.pidx`).
    #[arg(long, env = "POLICY_INDEX_DIR")]
    pub index_dir: PathBuf,
    /// The built catalogue: which policies are collections, and what they are called.
    #[arg(long, default_value = "catalogue.bin")]
    pub catalogue: PathBuf,
    /// The first chunk of the span. Mary (native tokens) began at slot 23,068,800: chunk 1068.
    #[arg(long, default_value_t = 1068)]
    pub from_chunk: u16,
    /// The last chunk of the span, inclusive. 100 days after Mary is chunk 1467.
    #[arg(long, default_value_t = 1467)]
    pub to_chunk: u16,
}

/// One policy's mints, by where each asset first appeared.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Spread {
    /// Distinct assets first minted inside the span.
    pub in_span: u32,
    /// Distinct assets first minted after it.
    pub after: u32,
    /// The chunk of the newest mint of any asset.
    pub last_chunk: u16,
}

/// Fold a policy's `(name_prefix, chunk, burned)` events into its [`Spread`] over
/// `from..=to`. An asset is placed by its earliest mint; a burn is not a mint.
pub fn spread(events: impl IntoIterator<Item = (u64, u16, bool)>, from: u16, to: u16) -> Spread {
    let mut first: BTreeMap<u64, u16> = BTreeMap::new();
    let mut last_chunk = 0;
    for (name, chunk, burned) in events {
        if burned {
            continue;
        }
        last_chunk = last_chunk.max(chunk);
        first
            .entry(name)
            .and_modify(|c| *c = (*c).min(chunk))
            .or_insert(chunk);
    }
    let mut out = Spread {
        last_chunk,
        ..Spread::default()
    };
    for chunk in first.into_values() {
        match chunk {
            c if c > to => out.after += 1,
            c if c >= from => out.in_span += 1,
            _ => {}
        }
    }
    out
}

/// The UTC day a chunk begins, `2021-03-01`.
fn day(chunk: u16) -> String {
    let unix = SHELLEY_UNIX + (u64::from(chunk) * CHUNK_SLOTS).saturating_sub(SHELLEY_SLOT);
    let days = (unix / 86_400) as i64;
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y}-{m:02}-{d:02}")
}

pub fn run(args: MintedBetweenArgs) -> Result<()> {
    let raw = std::fs::read(&args.catalogue)
        .with_context(|| format!("reading {}", args.catalogue.display()))?;
    let catalogue = collection_catalogue::decode(&raw)
        .map_err(|e| anyhow::anyhow!("{} is not a catalogue: {e}", args.catalogue.display()))?;
    let mut by_prefix: BTreeMap<u64, Vec<&collection_catalogue::Entry>> = BTreeMap::new();
    for entry in &catalogue.entries {
        by_prefix
            .entry(policy_prefix(&entry.policy))
            .or_default()
            .push(entry);
    }

    let base = Base::open(&base_path(&args.index_dir))?;
    let (covers_from, covers_to) = base.covers();
    eprintln!(
        "index: {} records, {} policies, chunks {covers_from}..={covers_to}; span {}..={} \
         ({} to {})",
        base.len(),
        base.policies(),
        args.from_chunk,
        args.to_chunk,
        day(args.from_chunk),
        day(args.to_chunk.saturating_add(1)),
    );

    let (mut policies, mut collections, mut closed, mut assets) = (0u32, 0u32, 0u32, 0u64);
    println!("policy\tname\tassets\tin_span\tafter\tfirst\tlast");
    let mut runs: Vec<_> = base
        .runs()
        .filter(|run| (args.from_chunk..=args.to_chunk).contains(&run.first_chunk))
        .collect();
    runs.sort_by_key(|run| run.first_chunk);
    for run in runs {
        policies += 1;
        let Some(entries) = by_prefix.get(&run.policy_prefix) else {
            continue;
        };
        let events = (run.start as usize..(run.start + run.len) as usize).map(|i| {
            let record = base.record_at_index(i);
            (record.name_prefix, record.chunk, record.burned)
        });
        let spread = spread(events, args.from_chunk, args.to_chunk);
        for entry in entries {
            collections += 1;
            closed += u32::from(spread.after == 0);
            assets += u64::from(spread.in_span);
            println!(
                "{}\t{}\t{}\t{}\t{}\t{}\t{}",
                entry.policy_hex(),
                entry.best_name().unwrap_or("?"),
                entry.assets,
                spread.in_span,
                spread.after,
                day(run.first_chunk),
                day(spread.last_chunk),
            );
        }
    }
    eprintln!(
        "{policies} policies first minted in the span; {collections} are catalogued collections, \
         {closed} of them with nothing minted after it; {assets} assets first minted in the span"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_asset_is_placed_by_its_first_mint_and_a_burn_is_not_one() {
        // Asset 1: minted in the span, burned, minted again after: still the span's.
        // Asset 2: minted after the span. Asset 3: only ever burned (never counted).
        let events = [
            (1, 1100, false),
            (1, 1200, true),
            (1, 2000, false),
            (2, 1500, false),
            (3, 1300, true),
        ];
        assert_eq!(
            spread(events, 1068, 1467),
            Spread {
                in_span: 1,
                after: 1,
                last_chunk: 2000,
            }
        );
        // Both ends of the span are in it.
        assert_eq!(
            spread([(1, 1068, false), (2, 1467, false)], 1068, 1467).in_span,
            2
        );
        assert_eq!(spread([(1, 1468, false)], 1068, 1467).after, 1);
    }

    #[test]
    fn mary_began_on_the_first_of_march_2021() {
        // Slot 23,068,800 is chunk 1068; 100 days on, chunk 1468 begins 9 June.
        assert_eq!(day(1068), "2021-03-01");
        assert_eq!(day(1468), "2021-06-09");
    }
}
