//! The QUERY-shaped read surface for a policy feed — wallet-sieve's serve
//! pattern, pointed at a policy instead of a wallet.
//!
//! # Why not the artifact path next door
//!
//! [`crate::serve`] answers `/api/token/{unit}` by building `spine.bin.gz` and
//! pushing it to R2, and a client fetches a static file. That is right for a
//! finished token's supply curve and wrong for a feed, for three reasons:
//!
//! - a reverse pass **corrects rows it has already published**, and an
//!   immutable artifact cannot express that;
//! - a feed is paged and windowed per reader, which is a query, not a file;
//! - coverage and progress change every chunk, and a consumer needs to watch
//!   them advance rather than poll for a finished object.
//!
//! So this sits ALONGSIDE that path rather than replacing it — token-explorer
//! depends on the artifacts and is untouched.
//!
//! # The shape is deliberately wallet-sieve's
//!
//! | wallet-sieve | here |
//! | --- | --- |
//! | `GET /flows/{target}` | `GET /policy/{policy}` |
//! | `GET /flows/{target}/tx/{hash}` | `GET /policy/{policy}/tx/{hash}` |
//! | `POST /flows/{target}/refresh` | `POST /policy/{policy}/refresh` |
//! | `GET /flows/{target}/events` | `GET /policy/{policy}/events` |
//!
//! Not for tidiness: `flow-explorer`'s `sieve.rs` already speaks this
//! vocabulary — job state, coverage floor, `history_pending` — so the worker
//! side is a near-copy against a different base URL rather than a new protocol.
//!
//! # Two rules carried over verbatim
//!
//! **A read never starts a walk.** `GET` answers from what is on disk. Only
//! `POST /refresh` queues work, and it is one pass at a time. The card path in
//! particular is reached by unauthenticated link previews on the consumer side,
//! and a read that queued a 200 GB sweep would be a denial-of-service surface.
//!
//! **Direction is derived here, never stored.** `delta` is signed and
//! undirected on purpose (see [`crate::store`]'s header); this layer turns it
//! into a feed row and is allowed to answer "ambiguous".

use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use axum::extract::{Path as AxPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use tokio_stream::wrappers::ReceiverStream;

use policy_archive::Movement;

use crate::archive::{self, PolicyArchive};

/// How a reverse pass for one policy is going.
///
/// `Running` carries real progress rather than a phase string: a policy pass
/// can run for minutes and the consumer is driving a progress bar, not a
/// spinner. The figures come straight from `reverse::Progress`.
#[derive(Clone, Debug, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum PolicyJob {
    Queued,
    Running {
        /// 0.0–1.0 through the requested range.
        fraction: f64,
        /// Lowest slot reached so far, and its date — "reaching back to…".
        floor: u64,
        date: String,
        chunks_done: u64,
        chunks_total: u64,
        written: u64,
        /// Transactions corrected in the most recent chunk. The consumer
        /// re-reads exactly these.
        updated: Vec<String>,
        unresolved: usize,
    },
    Done {
        written: u64,
        backfilled: usize,
        unresolved: usize,
        secs: f64,
    },
    Failed {
        error: String,
    },
}

impl PolicyJob {
    pub fn is_terminal(&self) -> bool {
        matches!(self, PolicyJob::Done { .. } | PolicyJob::Failed { .. })
    }
}

/// THE LOWER LOD — what a running JOB has walked so far. One per job in
/// flight; a policy with a walk job and two seek jobs running has three.
///
/// A pass spills its rows to disk as SEGMENTS while it walks
/// (`crate::segments`), in the archive's own format, so most of what it has
/// found is already servable through the same reader as the archive. What
/// is not on disk yet — at most one segment's worth — is mirrored here from
/// `Progress::rows` and cleared on `Progress::flushed`. Reads open the
/// archive WITH the pass's segments and fold the buffer on top: the same
/// shape at a lower level of durability, and a reader scrubbing into the
/// stretch being walked sees what has been walked so far.
///
/// `seq` is the manifest sequence the pass will write. A reader checks the
/// manifest for it: present means the pass landed, its segments have been
/// compacted into the archive's files, and this is stale — which closes the
/// race between the manifest rename and this being cleared, without a lock
/// across two structures.
pub struct Live {
    pub seq: u32,
    pub floor: u64,
    pub ceiling: u64,
    pub pending: usize,
    /// Segments flushed so far, in order, servable now.
    pub segments: Vec<(PathBuf, archive::FileKind)>,
    /// Rows not yet in a segment.
    pub buffer: Vec<Movement>,
}

impl Live {
    pub fn new(seq: u32) -> Self {
        Self {
            seq,
            floor: u64::MAX,
            ceiling: 0,
            pending: 0,
            segments: Vec::new(),
            buffer: Vec::new(),
        }
    }

    /// Take a chunk's rows — or, if the pass flushed at the end of it, the
    /// segments that now hold everything buffered so far.
    pub fn publish(&mut self, pass_dir: &Path, rows: &[Movement], flushed: &[archive::FileEntry]) {
        if flushed.is_empty() {
            self.buffer.extend_from_slice(rows);
            return;
        }
        for f in flushed {
            self.segments
                .push((pass_dir.join(&f.file), crate::segments::kind_of(&f.file)));
        }
        self.buffer.clear();
    }

    /// Is this row one of the pass's OWN transactions, as against a
    /// correction to one an earlier pass archived?
    fn own(&self, m: &Movement) -> bool {
        m.slot < self.ceiling || self.ceiling == 0
    }

    /// Transactions in the buffer this pass FOUND — the segments' are counted
    /// by their footers.
    fn buffered_txs(&self) -> u64 {
        self.buffer
            .iter()
            .filter(|m| self.own(m))
            .map(|m| m.tx_hash.as_slice())
            .collect::<HashSet<_>>()
            .len() as u64
    }

    fn buffered_slots(&self) -> (Option<u64>, Option<u64>) {
        (
            self.buffer.iter().map(|m| m.slot).min(),
            self.buffer.iter().map(|m| m.slot).max(),
        )
    }

    /// The buffer's histogram: transactions from the pass's own rows,
    /// movements from all of them.
    fn buffered_density(&self, bucket_secs: u64) -> Vec<policy_archive::DensityBucket> {
        let own: Vec<Movement> = self
            .buffer
            .iter()
            .filter(|m| self.own(m))
            .cloned()
            .collect();
        let mut out = crate::archive::density_of(&own, bucket_secs);
        let width = bucket_secs.max(1);
        for m in self
            .buffer
            .iter()
            .filter(|m| !self.own(m) && !m.is_placeholder())
        {
            let from = m.block_time / width * width;
            match out.iter_mut().find(|b| b.from_unix == from) {
                Some(b) => b.movements += 1,
                None => out.push(policy_archive::DensityBucket {
                    from_unix: from,
                    to_unix: from + width,
                    movements: 1,
                    ..policy_archive::DensityBucket::default()
                }),
            }
        }
        out.sort_by_key(|b| b.from_unix);
        out
    }

    /// The rows behind a page: the newest `limit` transactions below
    /// `before`, with every row of theirs — corrections included. Two passes
    /// over the rows and no clone of the rest, because this runs on every
    /// 2-second poll while a pass holds hundreds of thousands of rows.
    ///
    /// Candidates are this pass's OWN transactions — rows below its ceiling.
    /// Rows above it are corrections to transactions an earlier pass
    /// archived; those ride along only when their transaction is in
    /// `archived`, the page the archive just produced, so a correction the
    /// pass found lands on the archived row it corrects.
    fn page(&self, limit: usize, before: u64, archived: &HashSet<Vec<u8>>) -> Vec<Movement> {
        use std::collections::BTreeSet;
        let mut top: BTreeSet<(u64, &[u8])> = BTreeSet::new();
        for m in self
            .buffer
            .iter()
            .filter(|m| self.own(m) && m.slot < before)
        {
            let key = (m.slot, m.tx_hash.as_slice());
            if top.len() < limit {
                top.insert(key);
            } else if top.first().is_some_and(|min| key > *min) {
                top.pop_first();
                top.insert(key);
            }
        }
        let wanted: HashSet<&[u8]> = top.iter().map(|(_, h)| *h).collect();
        self.buffer
            .iter()
            .filter(|m| wanted.contains(m.tx_hash.as_slice()) || archived.contains(&m.tx_hash))
            .cloned()
            .collect()
    }
}

/// What a read sees: the archive — opened WITH every running job's segments
/// — and the jobs' buffers, or neither for a policy nobody has touched.
struct View<'a> {
    archive: Option<PolicyArchive>,
    lives: Vec<std::sync::MutexGuard<'a, Live>>,
    /// A pass has LANDED: the manifest exists. Not `archive.is_some()`, which
    /// a first walk's segments make true before anything has landed — and
    /// "first walk running" and "archive being topped up" are different
    /// statuses.
    landed: bool,
}

fn view<'a>(hub: &PolicyHub, policy: &str, jobs: &'a [Arc<Mutex<Live>>]) -> Result<View<'a>> {
    let dir = hub.policy_dir(policy);
    let manifest = archive::load_manifest(&dir)?;
    // A job that has LANDED has its segments compacted away and its buffer
    // stale; the manifest names its sequence and the archive alone is the
    // truth for it. The guards are taken in one order everywhere — the
    // scheduler's list order — so two reads cannot deadlock.
    let lives: Vec<std::sync::MutexGuard<'a, Live>> = jobs
        .iter()
        .map(|l| l.lock().expect("live"))
        .filter(|l| {
            !manifest
                .as_ref()
                .is_some_and(|m| m.passes.iter().any(|p| p.seq == l.seq))
        })
        .collect();
    let segments: Vec<(PathBuf, archive::FileKind)> =
        lives.iter().flat_map(|l| l.segments.clone()).collect();
    let archive = PolicyArchive::open_with(&dir, &segments)?;
    Ok(View {
        archive,
        lives,
        landed: manifest.is_some(),
    })
}

pub struct PolicyHub {
    pub data_dir: PathBuf,
    pub tokens: PathBuf,
    /// Root of the per-policy archives — Parquet plus a manifest, no
    /// database. See `archive.rs`.
    pub archive_dir: PathBuf,
    jobs: Mutex<HashMap<String, PolicyJob>>,
    /// tx hash → body over the snapshot, for resolving a seek's inputs on
    /// the spot. `None` without `--tx-index-dir`.
    pub(crate) index: Option<tx_index::IndexHandle>,
    /// (policy → its first mint's chunk) over the same snapshot. Held OPEN
    /// rather than opened per lookup: the answer is a binary search over a
    /// Where the policy's first mint is known from — the `runs.pidx` sidecar
    /// when the build wrote one, else `base.pidx`.
    ///
    /// MEASURED: the sidecar is 16 bytes a policy (3.7 MiB at 232,745), against
    /// 668 MiB for the whole base. Admission asks exactly one question of it, so
    /// it stays mapped for the life of the process.
    ///
    /// `None` without `--policy-index-dir`, and the walk then falls back to
    /// Koios exactly as before.
    pub(crate) policy_index: Option<policy_index::Floors>,
    /// Where that index lives, so the tail can extend its floor sidecar.
    ///
    /// `None` without `--policy-index-dir`, and then nothing tries.
    pub(crate) policy_index_dir: Option<PathBuf>,
    /// The pool: walk jobs, seek jobs, what is in flight. See
    /// `scheduler.rs`.
    pub(crate) sched: crate::scheduler::Scheduler,
    bearer: Option<String>,
    /// The address registry, loaded once at startup, and the stamp for its
    /// bytes. Read by every role/label/cohort lookup; recorded in each summary.
    pub registry: mitos_registry::Registry,
    pub stamp: crate::address_registry::Stamp,
    /// policy → (the archive's `updated_unix` it was folded at, the table).
    ///
    /// # ⚠️ Cached because the fold pages EVERY movement row
    ///
    /// A balance is a cumulative fold over all history, so answering "who holds
    /// it" reads the whole archive — the most expensive read in this API. The
    /// `/live` document is rebuilt by every policy DO every 150 seconds, and
    /// folding 31,388 rows per policy per tick to produce a number that changes
    /// hourly is the wrong trade.
    ///
    /// Keyed on the archive's own `updated_unix` rather than a clock: the
    /// answer is a pure function of the archive, so it is stale exactly when
    /// the archive has moved and never merely because time passed.
    holders: Mutex<HashMap<String, (u64, policy_archive::holders::Fold)>>,
    /// policy → (archive `updated_unix`, the price + volume series).
    ///
    /// Cached for the same reason as [`Self::holders`] and harder: the series
    /// folds the WHOLE archive's story, which on $NIKEPIG is 264,016
    /// observations merged with every movement. Keyed on the archive's own
    /// version, so it is recomputed when the archive moves and not before.
    series: Mutex<HashMap<String, (u64, Arc<policy_archive::series::Series>)>>,
    /// (policy, windows in seconds) → (archive `updated_unix`, the held-through table).
    ///
    /// Cached for the same reason as [`Self::holders`], and keyed the same way: the table is a
    /// whole-history fold plus a read of the observation tier, and it is a pure function of the
    /// archive because its reading is taken AT `updated_unix` rather than at the clock.
    held_through: HeldThroughCache,
    /// policy → the pool view folded from its observations.
    ///
    /// ⚠️ Not an artefact on disk, deliberately. The VIEW is tiny — a handful of
    /// pools — while what costs ~1 s on the widest archive here is READING AND
    /// DECODING the observation tier. So the thing worth keeping is the fold,
    /// in memory, where it can be refreshed by delta.
    ///
    /// Keyed on the archive's IMMUTABLE ceiling, not `updated_unix`: the tail
    /// writes observations every 300 s, and re-reading 40 MB to pick up a
    /// handful of rows is the mistake the series artefact already made once.
    /// Between immutable changes the view is refreshed above its own ceiling,
    /// which [`policy_archive::view::PolicyView::apply`] allows because it keeps
    /// the NEWEST sighting of each pool.
    views: Mutex<HashMap<String, CachedView>>,
    /// policy → unix second this service last served it.
    ///
    /// The tip warms the folds above after it writes a tail, and that warm is
    /// 56% of the tick's cost (2,014 ms of 3,614 MEASURED 2026-10-25) because
    /// it re-folds a cache keyed on `updated_unix`, which every tail write
    /// moves. A policy nobody is asking for is warmed for nobody — `/live`
    /// falls back to folding on the miss — and a COMPLETE archive is read from
    /// KV at the edge without reaching this process at all.
    reads: Mutex<HashMap<String, u64>>,
}

/// See [`PolicyHub::held_through`].
type HeldThroughCache = Mutex<HashMap<(String, Vec<u64>), (u64, Arc<archive::HeldThroughTable>)>>;

/// A policy's pool view, and what it cost to fold.
#[derive(Clone)]
struct CachedView {
    /// The archive's immutable ceiling when this was last folded from scratch.
    immutable_to: u64,
    view: Arc<policy_archive::view::PolicyView>,
    /// Observation rows folded. `/price` reports it.
    observations: usize,
}

/// What a [`PolicyHub`] is built from.
///
/// ⚠️ A STRUCT rather than eight positional arguments, and not merely to
/// satisfy a lint: four of these are `Option<PathBuf>`/`Option<String>` in a
/// row, so transposing two at the call site would compile cleanly and open the
/// wrong index — the tx-index as the policy index, say, which fails its magic
/// check loudly, or two paths swapped, which does not.
pub struct HubConfig {
    pub data_dir: PathBuf,
    pub tokens: PathBuf,
    pub archive_dir: PathBuf,
    /// A tx-index over the same snapshot, for seeks.
    pub tx_index_dir: Option<PathBuf>,
    /// A policy-index over the same snapshot, for first mints at admission.
    pub policy_index_dir: Option<PathBuf>,
    /// How many workers of each kind.
    pub pool: crate::scheduler::Pool,
    pub bearer: Option<String>,
    /// The address registry, loaded once at startup, and the stamp for its
    /// bytes — every summary this process folds records both.
    pub registry: mitos_registry::Registry,
    pub stamp: crate::address_registry::Stamp,
}

impl PolicyHub {
    pub fn new(cfg: HubConfig) -> Arc<Self> {
        let HubConfig {
            data_dir,
            tokens,
            archive_dir,
            tx_index_dir,
            policy_index_dir,
            pool,
            bearer,
            registry,
            stamp,
        } = cfg;
        let index = tx_index_dir.and_then(|dir| {
            match tx_index::IndexHandle::open(&dir, &data_dir.join("immutable")) {
                Ok(h) => {
                    let cov = h.get().coverage();
                    tracing::info!(
                        dir = %dir.display(),
                        base_entries = cov.base_entries,
                        newest_chunk = ?cov.newest_chunk,
                        "policy: tx-index open — seeks resolve inputs on the spot"
                    );
                    Some(h)
                }
                Err(e) => {
                    tracing::warn!(dir = %dir.display(), error = %format!("{e:#}"), "policy: tx-index NOT open — seeks leave inputs to the descent");
                    None
                }
            }
        });
        let policy_index = policy_index_dir.clone().and_then(|dir| {
            match policy_index::Floors::open(&dir) {
                Ok(Some(f)) => {
                    let (from, to) = f.covers();
                    tracing::info!(
                        dir = %dir.display(),
                        source = f.source(),
                        policies = f.len(),
                        covers = format!("{from}..={to}"),
                        "policy: policy-index open — first mints resolve locally"
                    );
                    Some(f)
                }
                Ok(None) => {
                    tracing::warn!(dir = %dir.display(), "policy: no policy-index under this directory — first mints fall back to koios");
                    None
                }
                Err(e) => {
                    // A warning, not a failure: the floor probe falls back to
                    // Koios, and a walk with no floor is slow rather than
                    // wrong. Refusing to start over a missing index would make
                    // an optimisation load-bearing.
                    tracing::warn!(dir = %dir.display(), error = %format!("{e:#}"), "policy: policy-index NOT open — first mints fall back to koios");
                    None
                }
            }
        });
        let hub = Arc::new(Self {
            data_dir,
            tokens,
            archive_dir,
            jobs: Mutex::new(HashMap::new()),
            index,
            policy_index,
            policy_index_dir,
            sched: crate::scheduler::Scheduler::new(),
            bearer,
            registry,
            stamp,
            holders: Mutex::new(HashMap::new()),
            series: Mutex::new(HashMap::new()),
            held_through: Mutex::new(HashMap::new()),
            views: Mutex::new(HashMap::new()),
            reads: Mutex::new(HashMap::new()),
        });
        crate::scheduler::spawn(Arc::clone(&hub), pool);
        hub
    }

    /// The policy's first mint from the local index, as a slot.
    ///
    /// Called at ADMISSION — once per policy, when a caller asked for a walk
    /// without saying where the mint is. Not per job: four walk workers on one
    /// policy would otherwise ask four times, and on the Koios path that was
    /// four network calls.
    ///
    /// 🔑 **A chunk's first slot is by construction at or below any mint
    /// inside it**, so this under-shoots by less than one chunk with no margin
    /// arithmetic. That matters because the error directions are not
    /// symmetric: a floor too LOW costs reading, a floor too HIGH truncates an
    /// archive AND lets it call itself complete.
    ///
    /// `None` for a policy the index has not reached — which is exactly the
    /// newly-minted policy the snapshot predates, and precisely why the Koios
    /// fallback still earns its place.
    pub(crate) fn first_mint_from_index(&self, policy_hex: &str) -> Option<u64> {
        let index = self.policy_index.as_ref()?;
        let policy = hex::decode(policy_hex).ok()?;
        let chunk = index.first_chunk_of(policy_index::policy_prefix(&policy))?;
        let slot = u64::from(chunk) * crate::registry::CHUNK_SLOTS;
        tracing::info!(
            policy = policy_hex,
            slot,
            chunk,
            source = index.source(),
            "policy: first mint at admission"
        );
        Some(slot)
    }

    pub(crate) fn set(&self, policy: &str, state: PolicyJob) {
        self.jobs
            .lock()
            .expect("jobs")
            .insert(policy.to_string(), state);
    }

    fn get(&self, policy: &str) -> Option<PolicyJob> {
        self.jobs.lock().expect("jobs").get(policy).cloned()
    }

    /// The policy's archive directory.
    pub(crate) fn policy_dir(&self, policy: &str) -> PathBuf {
        crate::archive::policy_dir(&self.archive_dir, policy)
    }

    /// Every policy with an archive on disk, sorted — what the volatile
    /// tail follower keeps a tail for. From the DIRECTORY rather than a
    /// registry: an archive is the only thing that makes a tail useful, and
    /// it is also the only thing a tail can be recorded against.
    pub(crate) fn archived_policies(&self) -> Vec<String> {
        let Ok(entries) = std::fs::read_dir(&self.archive_dir) else {
            return Vec::new();
        };
        let mut out: Vec<String> = entries
            .flatten()
            .filter(|e| e.path().join(crate::archive::MANIFEST).exists())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.len() == 56 && n.chars().all(|c| c.is_ascii_hexdigit()))
            .collect();
        out.sort();
        out
    }

    /// A sequence for a new pass on this policy, from the SAME allocator
    /// the scheduler's jobs draw from.
    ///
    /// The volatile tail used to take `manifest.next_seq()` of its own,
    /// which collides: the scheduler counts up in memory from the sequence
    /// it read once, so a tail that guessed the same number would put two
    /// passes with one `seq` in the manifest and leave `latest_pass()`
    /// ambiguous.
    pub(crate) fn next_pass_seq(&self, policy: &str) -> u32 {
        self.sched.next_seq(self, policy)
    }

    /// The lock held across a manifest read-modify-write for one policy.
    /// Shared with the scheduler's landings — the volatile tail is one more
    /// writer of the same file.
    pub(crate) fn landing_lock(&self, policy: &str) -> Arc<Mutex<()>> {
        self.sched.lock_for(policy)
    }

    /// Record that this service served `policy`, so the tip knows whether
    /// warming its folds is for a reader or for nobody.
    ///
    /// ⚠️ Capped. The path this is called from is public, so an unbounded map
    /// keyed by a caller-supplied hex string is a memory leak with extra steps.
    /// Past the cap a NEW key is simply not tracked, and an untracked policy is
    /// warmed never — that costs a reader one fold, not the box its memory.
    pub(crate) fn touch(&self, policy: &str) {
        const TRACK_LIMIT: usize = 1024;
        let mut reads = self.reads.lock().expect("reads");
        if reads.len() >= TRACK_LIMIT && !reads.contains_key(policy) {
            return;
        }
        reads.insert(policy.to_string(), unix_now());
    }

    /// Has anything asked for `policy` within `window`?
    pub(crate) fn recently_read(&self, policy: &str, window: Duration) -> bool {
        let reads = self.reads.lock().expect("reads");
        let Some(last) = reads.get(policy) else {
            return false;
        };
        unix_now().saturating_sub(*last) <= window.as_secs()
    }

    /// The snapshot's tip: the first slot of the chunk after the newest on
    /// disk. Read from the directory each time — a refresh can land while
    /// the service runs, and listing nine thousand names is milliseconds.
    pub(crate) fn tip_slot(&self) -> u64 {
        chain_sieve::list_chunks(&self.data_dir.join("immutable"), 0)
            .ok()
            .and_then(|c| c.last().copied())
            .map_or(0, |c| (c + 1) * mitos_chain_walk::mithril::CHUNK_SLOTS)
    }

    /// Is a walk wanted or running for this policy?
    fn walking(&self, policy: &str) -> bool {
        self.sched.walking(policy)
    }

    fn authorised(&self, headers: &HeaderMap) -> bool {
        let Some(expected) = &self.bearer else {
            return true;
        };
        headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .is_some_and(|t| t == expected)
    }
}

/// Coverage as a reader sees it: the archive's, widened by whatever the
/// running jobs have reached. Nothing for either is a policy nobody has
/// touched. `status` is judged from `landed`, a walk being `wanted`, and the
/// last `job` — see [`walk_status`].
fn merged_coverage(
    archive: Option<&PolicyArchive>,
    lives: &[&Live],
    landed: bool,
    wanted: bool,
    job: Option<&PolicyJob>,
) -> CoverageDto {
    let cov = archive.map(|a| a.coverage());
    let live_floor = lives
        .iter()
        .map(|l| l.floor)
        .filter(|f| *f != u64::MAX)
        .min();
    let live_ceiling = lives.iter().map(|l| l.ceiling).filter(|c| *c != 0).max();
    let min = |a: Option<u64>, b: Option<u64>| match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    };
    let max = |a: Option<u64>, b: Option<u64>| match (a, b) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, b) => a.or(b),
    };
    CoverageDto {
        cached: cov.is_some() || !lives.is_empty(),
        walked_from: min(cov.as_ref().and_then(|c| c.walked_from), live_floor),
        walked_to: max(cov.as_ref().and_then(|c| c.walked_to), live_ceiling),
        first_slot: min(
            cov.as_ref().and_then(|c| c.first_slot),
            lives.iter().filter_map(|l| l.buffered_slots().0).min(),
        ),
        last_slot: max(
            cov.as_ref().and_then(|c| c.last_slot),
            lives.iter().filter_map(|l| l.buffered_slots().1).max(),
        ),
        total_txs: cov.as_ref().map_or(0, |c| c.total_txs)
            + lives.iter().map(|l| l.buffered_txs()).sum::<u64>(),
        units: cov.as_ref().map_or(0, |c| c.units),
        unresolved: lives
            .iter()
            .map(|l| l.pending as u64)
            .max()
            .unwrap_or_else(|| cov.as_ref().map_or(0, |c| c.unresolved)),
        status: walk_status(landed, wanted, job),
        // While a job runs the verdict is not in yet; the archive's stands
        // until the job lands and the manifest is rederived.
        completeness: cov
            .as_ref()
            .map_or(policy_archive::Completeness::Unrecorded, |c| c.completeness)
            .as_wire(),
        // THE RANGES: what the archive has read, tagged by which chain it
        // came from, plus what the running jobs have reached so far. The
        // immutable stretches merge with each other and the volatile tail
        // stands apart — they are summed differently, so a reader has to be
        // able to tell them apart.
        ranges: {
            let mut immutable: Vec<archive::SlotRange> = cov
                .as_ref()
                .map_or_else(Vec::new, |c| c.immutable_ranges.clone());
            immutable.extend(lives.iter().filter_map(|l| reached(l)));
            let mut out: Vec<SlotSpanDto> = policy_archive::merge_ranges(immutable)
                .into_iter()
                .map(SlotSpanDto::reading)
                .collect();
            out.extend(
                cov.as_ref()
                    .into_iter()
                    .flat_map(|c| c.volatile.iter().copied())
                    .map(SlotSpanDto::of),
            );
            out.sort_by_key(|s| (s.from, s.to));
            out
        },
        reading: lives
            .iter()
            .filter_map(|l| reached(l))
            .map(SlotSpanDto::reading)
            .collect(),
    }
}

/// The stretch a running job has read so far: from where it has got to,
/// up to its ceiling. `None` before its first chunk.
fn reached(l: &Live) -> Option<archive::SlotRange> {
    match (l.floor, l.ceiling) {
        (u64::MAX, _) | (_, 0) => None,
        (from, to) => Some(archive::SlotRange::new(from.min(to), to)),
    }
}

// ─── wire types ──────────────────────────────────────────────────────────────

/// One transaction on the feed. Typed throughout, per the house rule.
#[derive(Serialize)]
pub struct FeedRowDto {
    pub tx: String,
    pub slot: u64,
    /// Unix seconds of the containing block.
    pub time: u64,
    pub units: Vec<UnitMoveDto>,
}

#[derive(Serialize)]
pub struct UnitMoveDto {
    pub name_hex: String,
    /// Net mint: 0 transfer, positive mint, negative burn.
    pub net_mint: i64,
    /// What happened, as far as the deltas can say.
    pub direction: DirectionDto,
    /// Every party that moved this unit — the primitive, so a consumer can
    /// reach its own verdict where `direction` declines to.
    pub parties: Vec<PartyMoveDto>,
}

/// The read-time derivation `store` refuses to bake in.
#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DirectionDto {
    /// Exactly one loser and one gainer.
    Transfer { from: String, to: String },
    /// Created here; one recipient.
    Mint { to: String },
    /// Destroyed here; one source.
    Burn { from: String },
    /// Several parties on a side — a batched fill, a bulk move. Stated, never
    /// guessed: the "largest delta is the sender" rule is wrong exactly here.
    Ambiguous,
    /// The source sits below the walk's floor, so only the arrival is known.
    /// Distinct from `Ambiguous`: this resolves by walking deeper, that does
    /// not resolve at all.
    SourceBelowFloor { to: String },
}

#[derive(Serialize)]
pub struct PartyMoveDto {
    pub address: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stake: Option<String>,
    pub amount: i64,
}

#[derive(Serialize)]
pub struct CoverageDto {
    /// Has any pass ever run for this policy?
    pub cached: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub walked_from: Option<u64>,
    /// Highest slot covered — the top of the coverage claim. `last_slot` is
    /// the newest ROW, which is not the same thing: covered-and-quiet and
    /// not-covered look identical without this.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub walked_to: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_slot: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_slot: Option<u64>,
    pub total_txs: u64,
    pub units: u64,
    /// Movements whose source is below the floor. Non-zero is NORMAL on a
    /// progressive walk and must reach the screen — a feed that hides it
    /// presents a partial history as a whole one.
    pub unresolved: u64,
    /// Where the walk stands: whether a pass has landed, and whether one is
    /// queued, running or failed. See [`WalkStatus`]; coverage is still
    /// moving while it is `queued`, `walking` or `refreshing`.
    pub status: WalkStatus,
    /// `complete` | `partial` | `unrecorded` — whether these numbers are
    /// holdings, a window of movement, or unknown.
    ///
    /// On the wire because the consumer cannot derive it: `walked_from` alone
    /// looks sufficient and is not — on a shallow walk the floor sits below the
    /// earliest transaction found, so every partial ledger would read as
    /// complete. Only the walk knows, so only the walk says.
    pub completeness: &'static str,
    /// Every stretch READ — the archive's ranges and what every running
    /// job has reached so far — merged, ascending. `walked_from` /
    /// `walked_to` are its extremes.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub ranges: Vec<SlotSpanDto>,
    /// The stretches jobs are reading right now.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub reading: Vec<SlotSpanDto>,
}

#[derive(Serialize)]
pub struct SlotSpanDto {
    pub from: u64,
    pub to: u64,
    /// `immutable` | `volatile`. A consumer that predates the volatile tail
    /// defaults it to immutable, which is what every span used to be.
    pub kind: &'static str,
}

impl SlotSpanDto {
    fn of(span: policy_archive::manifest::Span) -> Self {
        Self {
            from: span.from,
            to: span.to,
            kind: match span.kind {
                archive::RangeKind::Immutable => "immutable",
                archive::RangeKind::Volatile => "volatile",
            },
        }
    }

    /// A stretch a job is reading right now. Always settled: a job only
    /// reads the immutable chain.
    fn reading(r: archive::SlotRange) -> Self {
        Self {
            from: r.from,
            to: r.to,
            kind: "immutable",
        }
    }
}

#[derive(Deserialize)]
pub struct SeekQuery {
    pub at: u64,
}

#[derive(Serialize)]
pub struct PolicyFeedResponse {
    pub policy: String,
    #[serde(flatten)]
    pub coverage: CoverageDto,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub job: Option<PolicyJob>,
    pub rows: Vec<FeedRowDto>,
}

#[derive(Serialize)]
pub struct PolicyRowAtResponse {
    pub policy: String,
    /// False means no pass has ever run — distinct from "ran, and this
    /// transaction is not one of ours". A consumer renders them differently.
    pub cached: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row: Option<FeedRowDto>,
}

#[derive(Deserialize)]
pub struct FeedQuery {
    pub limit: Option<u32>,
    pub before_slot: Option<u64>,
}

#[derive(Deserialize)]
pub struct RefreshQuery {
    /// Where to stop — the policy's first mint. Absent walks to the
    /// registry's floor, or genesis.
    pub to_slot: Option<u64>,
}

#[derive(Deserialize)]
pub struct DensityQuery {
    /// Bucket width in seconds. Defaults to a day, which is the archive's own
    /// resolution; coarser is summed up, finer is answered at a day.
    pub bucket: Option<u64>,
}

/// One bar of the activity histogram.
#[derive(Serialize)]
pub struct DensityBucketDto {
    /// Bucket start, unix seconds.
    pub t: u64,
    /// Bucket width, seconds.
    pub span: u64,
    /// Attributed movements — rows with a party.
    pub movements: u64,
    pub txs: u64,
    /// Transactions that minted / burned any unit.
    pub mints: u64,
    pub burns: u64,
}

/// `GET /policy/{p}/density` — the density tier. How much happened when,
/// over EVERYTHING the archive covers, from the footers alone.
///
/// The same shape the archive's footer answers with, so the consumer's spine
/// draws the true shape of a policy's life whether or not any rows have been
/// paged in.
#[derive(Serialize)]
pub struct PolicyDensityResponse {
    pub policy: String,
    pub cached: bool,
    pub bucket_secs: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub walked_from: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub walked_to: Option<u64>,
    pub completeness: &'static str,
    pub buckets: Vec<DensityBucketDto>,
}

// ─── derivation ──────────────────────────────────────────────────────────────

/// Turn signed per-party deltas into a direction, or decline.
///
/// Split out and pure because it is the one piece of judgement in this module,
/// and the failure mode — confidently naming the wrong sender on a batched fill
/// — is invisible in the output.
pub fn direction(unit: &archive::UnitMove) -> DirectionDto {
    use policy_archive::feed::Direction;
    // The rule lives in the crate, so a Worker reading R2 derives the same
    // direction from the same rows. This is only the spelling.
    match policy_archive::feed::direction(unit) {
        Direction::Mint { to } => DirectionDto::Mint { to },
        Direction::Burn { from } => DirectionDto::Burn { from },
        Direction::Transfer { from, to } => DirectionDto::Transfer { from, to },
        Direction::SourceBelowFloor { to } => DirectionDto::SourceBelowFloor { to },
        Direction::Ambiguous => DirectionDto::Ambiguous,
    }
}

fn to_dto(row: archive::FeedRow) -> FeedRowDto {
    FeedRowDto {
        tx: hex::encode(&row.tx_hash),
        slot: row.slot,
        time: row.block_time,
        units: row
            .units
            .into_iter()
            .map(|u| UnitMoveDto {
                name_hex: hex::encode(&u.name),
                net_mint: u.net_mint,
                direction: direction(&u),
                parties: u
                    .parties
                    .iter()
                    .map(|p| PartyMoveDto {
                        stake: crate::walk::stake_of(&p.address),
                        address: p.address.clone(),
                        amount: p.amount,
                    })
                    .collect(),
            })
            .collect(),
    }
}

// ─── handlers ────────────────────────────────────────────────────────────────

pub struct ApiError(StatusCode, String);

impl axum::response::IntoResponse for ApiError {
    fn into_response(self) -> axum::response::Response {
        (self.0, self.1).into_response()
    }
}

fn parse_policy(p: &str) -> Result<String, ApiError> {
    let p = p.to_lowercase();
    if p.len() != 56 || !p.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "expected a 56-character hex policy id".into(),
        ));
    }
    Ok(p)
}

fn gate(hub: &PolicyHub, headers: &HeaderMap) -> Result<(), ApiError> {
    if hub.authorised(headers) {
        Ok(())
    } else {
        Err(ApiError(StatusCode::UNAUTHORIZED, "unauthorized".into()))
    }
}

/// `GET /policy/{policy}` — cached rows newest-first, plus coverage and any
/// running pass. **Never starts one.**
pub async fn feed(
    State(hub): State<Arc<PolicyHub>>,
    headers: HeaderMap,
    AxPath(policy): AxPath<String>,
    Query(q): Query<FeedQuery>,
) -> Result<Json<PolicyFeedResponse>, ApiError> {
    gate(&hub, &headers)?;
    let policy = parse_policy(&policy)?;
    let job = hub.get(&policy);
    let wanted = hub.walking(&policy);
    let limit = q.limit.unwrap_or(200).clamp(0, 5_000);
    let before = q.before_slot.unwrap_or(u64::MAX);

    // TWO TIERS OF THE SAME ROWS: the archive's (segments included), and the
    // running jobs' buffers. Both are unfolded movements, appended and
    // folded once, so a correction a live job found for an archived
    // transaction lands on it.
    let jobs = hub.sched.inflight_for(&policy);
    let View {
        mut archive,
        lives,
        landed,
    } = view(&hub, &policy, &jobs).map_err(internal)?;
    let mut rows: Vec<Movement> = match archive.as_mut() {
        Some(a) if limit > 0 => a.movements_page(limit, q.before_slot).map_err(internal)?,
        _ => Vec::new(),
    };
    if limit > 0 {
        let archived: HashSet<Vec<u8>> = rows.iter().map(|m| m.tx_hash.clone()).collect();
        for l in &lives {
            rows.extend(l.page(limit as usize, before, &archived));
        }
    }
    let live_refs: Vec<&Live> = lives.iter().map(|g| &**g).collect();
    let coverage = merged_coverage(archive.as_ref(), &live_refs, landed, wanted, job.as_ref());
    let mut folded = crate::archive::fold_rows(rows);
    folded.truncate(limit as usize);
    Ok(Json(PolicyFeedResponse {
        policy,
        coverage,
        job,
        rows: folded.into_iter().map(to_dto).collect(),
    }))
}

/// `GET /policy/{policy}/density?bucket=` — the histogram, from footers.
pub async fn density(
    State(hub): State<Arc<PolicyHub>>,
    headers: HeaderMap,
    AxPath(policy): AxPath<String>,
    Query(q): Query<DensityQuery>,
) -> Result<Json<PolicyDensityResponse>, ApiError> {
    gate(&hub, &headers)?;
    let policy = parse_policy(&policy)?;
    // An hour at the finest, a month at the coarsest — anything else is a
    // request for the raw rows, which is the feed's job.
    let bucket_secs = q.bucket.unwrap_or(86_400).clamp(3_600, 31 * 86_400);
    let jobs = hub.sched.inflight_for(&policy);
    let View {
        archive,
        lives,
        landed,
    } = view(&hub, &policy, &jobs).map_err(internal)?;
    // The footers' histogram — segments included — plus every buffer's.
    let from_archive = archive
        .as_ref()
        .map_or_else(Vec::new, |a| a.density(bucket_secs));
    let from_live = lives.iter().fold(Vec::new(), |acc, l| {
        crate::archive::merge_density(acc, l.buffered_density(bucket_secs))
    });
    let live_refs: Vec<&Live> = lives.iter().map(|g| &**g).collect();
    let coverage = merged_coverage(
        archive.as_ref(),
        &live_refs,
        landed,
        hub.walking(&policy),
        hub.get(&policy).as_ref(),
    );
    let buckets = crate::archive::merge_density(from_archive, from_live)
        .into_iter()
        .map(|b| DensityBucketDto {
            t: b.from_unix,
            span: b.to_unix - b.from_unix,
            movements: b.movements,
            txs: b.txs,
            mints: b.mints,
            burns: b.burns,
        })
        .collect();
    Ok(Json(PolicyDensityResponse {
        policy,
        cached: coverage.cached,
        bucket_secs,
        walked_from: coverage.walked_from,
        walked_to: coverage.walked_to,
        completeness: coverage.completeness,
        buckets,
    }))
}

// ─── the interpretive tiers ──────────────────────────────────────────────────
//
// Everything below serves what the `archive` CLI has been able to print since
// 2026-09-08 but nothing could FETCH. The rows, the graph and the density tier
// were reachable over HTTP; price, trades and the supply reconciliation were
// not, so a consumer could draw who-moved-what and nothing about what any of
// it meant.

/// One side of a pair, as far as this policy's own archive can state it.
#[derive(Serialize)]
pub struct PairDepthDto {
    /// ⚠️ **RAW quote units per RAW base unit — not a display price.**
    ///
    /// Named the long way on purpose. For an ADA pair the quote is
    /// **lovelace**, so $PERP reads `226.58` here and `0.00022658 ADA` on a
    /// screen — a consumer that renders this field directly is wrong by 10⁶.
    ///
    /// Converting to a display price needs BOTH sides' decimals, and this
    /// archive knows neither: decimals live in the token registry, and the
    /// on-chain asset name is identity only. That is why the conversion is
    /// left to the caller rather than guessed at here.
    ///
    /// `None` on a zero base — a pool holding none of the asset prices
    /// nothing. **Never rendered as zero.**
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quote_per_base_raw: Option<f64>,
    pub base: String,
    pub quote: String,
    pub pools: usize,
    /// The thinnest quote-side reserve of any contributing pool — the
    /// aggregate's weakest link.
    pub thinnest: i64,
    /// The DEEPEST contributing pool's quote reserve — what decides whether
    /// ANY pool here is worth quoting. `thinnest` answers the other question.
    #[serde(default)]
    pub deepest: i64,
    /// Hex policy of what the asset is paired WITH; **empty means ADA**, and
    /// that is the only case where the quote's decimals are known (6).
    pub quote_policy: String,
    /// Hex asset name — IDENTITY only. Never decode it for display; the token
    /// registry is authoritative for that.
    pub quote_name: String,
}

fn depth_dto(d: &policy_archive::PairDepth) -> PairDepthDto {
    PairDepthDto {
        quote_per_base_raw: d.rate(),
        // i128 as a string: a reserve can exceed what JSON numbers carry
        // safely, and a silently-rounded reserve is a silently-wrong price.
        base: d.base.to_string(),
        quote: d.quote.to_string(),
        pools: d.pools,
        thinnest: d.thinnest,
        deepest: d.deepest,
        quote_policy: hex::encode(&d.quote_unit.policy),
        quote_name: hex::encode(&d.quote_unit.name),
    }
}

/// `GET /policy/{p}/price` — spot, and a name for everything it cannot price.
///
/// ⚠️ The three lists are not degrees of confidence, they are different
/// CLAIMS, and collapsing them is how a price halves without anyone noticing:
///
/// - `ada` — priced, constant-product, ADA-paired. `None` is **UNDEFINED**,
///   never zero.
/// - `unresolved` — real reserves against a non-ADA unit. Pricing it needs
///   THAT unit's own archive; this one cannot and does not guess.
/// - `unpriceable` — real reserves under a model this crate will not evaluate
///   (a bonding curve is not constant-product). Reported so the liquidity is
///   visible without being priced.
#[derive(Serialize)]
pub struct PolicyPriceResponse {
    pub policy: String,
    pub cached: bool,
    /// The slot the price is defended AT. Piecewise-constant, so this is the
    /// last figure the archive can defend — not an estimate of "now".
    pub at_slot: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ada: Option<PairDepthDto>,
    /// Every contributing pool sits below the depth floor: the aggregate is
    /// still the right sum, but no single pool is worth quoting alone.
    /// ⚠️ NOT ONE contributing pool clears the depth floor — so the aggregate
    /// is a sum, not a price anyone could trade at.
    ///
    /// Was computed from `thinnest`, which answers the OPPOSITE question
    /// ("does EVERY pool clear it"), so one dust pool beside four deep ones
    /// raised this flag. $NIKEPIG: a 3 ₳ pool beside a 54,853 ₳ pool.
    pub thin: bool,
    pub depth_floor_lovelace: i64,
    pub unresolved: Vec<PairDepthDto>,
    pub unpriceable: Vec<PairDepthDto>,
    /// Pools last seen longer ago than the staleness horizon: real when
    /// written, possibly withdrawn since, and excluded from the price. See
    /// `policy_archive::price::DEFAULT_STALE_AFTER_SLOTS`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stale: Vec<PairDepthDto>,
    /// How far back a sighting may be and still count, in slots.
    pub stale_after_slots: u64,
    pub observations: usize,
}

pub async fn price(
    State(hub): State<Arc<PolicyHub>>,
    headers: HeaderMap,
    AxPath(policy): AxPath<String>,
) -> Result<Json<PolicyPriceResponse>, ApiError> {
    gate(&hub, &headers)?;
    let policy = parse_policy(&policy)?;
    Ok(Json(price_of(&hub, policy).map_err(internal)?.0))
}

/// The price projection, and the [`PolicyView`](policy_archive::view::PolicyView)
/// it was read off.
///
/// Split out so [`live`] can answer price AND supply from ONE fold at ONE
/// moment. The route above is unchanged; this is the same body with the
/// gate and the `Json` wrapper lifted off.
fn price_of(
    hub: &PolicyHub,
    policy: String,
) -> anyhow::Result<(PolicyPriceResponse, Arc<policy_archive::view::PolicyView>)> {
    let dir = hub.policy_dir(&policy);
    let manifest = archive::load_manifest(&dir)?;
    let (view, observations) = view_of(hub, &policy)?;
    // Judged at the coverage ceiling, as the pool table is: see `judged_at`.
    let at = judged_to(
        manifest.as_ref().and_then(|m| m.walk_to()),
        view.ceiling().unwrap_or(0),
    );
    // ONE fold; the response and anything else asked of this policy this
    // request are projections off it.
    let spot = view.spot(at, &policy_archive::view::Projection::default());
    let floor = policy_archive::price::DEFAULT_FLOOR_LOVELACE;
    Ok((
        PolicyPriceResponse {
            policy,
            cached: manifest.is_some(),
            at_slot: at,
            // ⚠️ `any_pool_above`, which now answers the question its name
            // asks. It used to be `thinnest >= floor` — "does EVERY pool clear
            // it" — so one dust pool made a token with 54,853 ₳ of depth
            // report that nothing was tradeable.
            thin: spot.ada.as_ref().is_some_and(|d| !d.any_pool_above(floor)),
            ada: spot.ada.as_ref().map(depth_dto),
            depth_floor_lovelace: floor,
            unresolved: spot.unresolved.iter().map(depth_dto).collect(),
            unpriceable: spot.unpriceable.iter().map(depth_dto).collect(),
            stale: spot.stale.iter().map(depth_dto).collect(),
            stale_after_slots: policy_archive::price::DEFAULT_STALE_AFTER_SLOTS,
            observations,
        },
        view,
    ))
}

/// The policy's pool view — folded once, refreshed by delta.
///
/// ⚠️ The observations tier is the most expensive read in this API (40 MB on
/// the widest archive here), and `/price` and `/live` each re-read and re-folded
/// all of it to answer a question whose answer is a handful of pools. The view
/// is order-independent — [`policy_archive::view::PolicyView::apply`] keeps the
/// newest sighting and tracks its ceiling — so a refresh applies only what has
/// arrived since the last one.
fn view_of(
    hub: &PolicyHub,
    policy: &str,
) -> anyhow::Result<(Arc<policy_archive::view::PolicyView>, usize)> {
    let dir = hub.policy_dir(policy);
    let manifest = archive::load_manifest(&dir)?;
    let immutable = manifest
        .as_ref()
        .map(crate::archive::immutable_to)
        .unwrap_or(0);
    let held = hub.views.lock().expect("views cache").get(policy).cloned();

    if let Some(cached) = held
        && cached.immutable_to == immutable
    {
        let above = match &manifest {
            Some(m) => crate::archive::read_observations_above(
                &dir,
                m,
                cached.view.ceiling().unwrap_or(0),
            )?,
            None => Vec::new(),
        };
        if above.is_empty() {
            return Ok((cached.view, cached.observations));
        }
        let mut view = (*cached.view).clone();
        for o in &above {
            view.apply(o);
        }
        let observations = cached.observations + above.len();
        let view = Arc::new(view);
        hub.views.lock().expect("views cache").insert(
            policy.to_string(),
            CachedView {
                immutable_to: immutable,
                view: Arc::clone(&view),
                observations,
            },
        );
        return Ok((view, observations));
    }

    // Cold, or the IMMUTABLE coverage moved — which can add rows BELOW the
    // ceiling (a top-up walk reaches older slots), so a delta is not enough.
    let rows = match &manifest {
        Some(m) => crate::archive::read_observations(&dir, m)?,
        None => Vec::new(),
    };
    let view = Arc::new(policy_archive::view::PolicyView::from_observations(&rows));
    let observations = rows.len();
    hub.views.lock().expect("views cache").insert(
        policy.to_string(),
        CachedView {
            immutable_to: immutable,
            view: Arc::clone(&view),
            observations,
        },
    );
    Ok((view, observations))
}

/// One pool, as the archive last saw it.
///
/// The per-pool rows behind [`PolicyPriceResponse`], which only sums them. A
/// caller that must SPEND a pool — a fast buy naming the exact pool UTxO —
/// needs to know which pools exist, not how deep they are together.
///
/// ⚠️ Discovery, not a quote. The reserves are the last sighting, and a pool is
/// only sighted when touched while holding the asset; a caller pricing a trade
/// reads the pool from chain at the moment it trades.
#[derive(Serialize)]
pub struct PoolDto {
    /// `splash`, `cswap`, `minswap`, … — as the decoder named it.
    pub venue: String,
    /// The pool script address, bech32. One address can host many pools, so
    /// this alone is not an identity.
    pub address: String,
    /// The pool INSTANCE: the asset that identifies it among its neighbours —
    /// Splash's pool NFT, CSwap's LP token. Hex.
    pub key_policy: String,
    pub key_name: String,
    /// `priced`, `off-model`, `stale` or `unusable` — the same judgement the
    /// price applies (`policy_archive::view::Bucket`). Only `priced` pools are
    /// in its sum.
    pub bucket: &'static str,
    pub last_seen_slot: u64,
    /// The hash of the transaction that produced the last sighting.
    pub last_tx: String,
    /// The watched policy's reserve, raw, as a string (see `PairDepthDto`).
    pub base: String,
    /// The far side's reserve, raw. Absent when the venue does not publish it —
    /// which is not zero.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quote: Option<String>,
    /// What the asset is paired WITH, hex; empty policy and name mean ADA.
    /// Absent when the pair is unknown.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quote_policy: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quote_name: Option<String>,
    pub ada_paired: bool,
    /// ADA-paired with at least the depth floor on the ADA side: worth quoting
    /// on its own.
    pub above_floor: bool,
    /// The pricing model the decoder claimed (`constant-product`, …).
    pub pricing: String,
}

/// `GET /policy/{p}/pools` — every pool the archive has seen holding the asset.
///
/// # Reading an empty list
///
/// An empty `pools` is several different answers, and `status` says which —
/// see [`WalkStatus`]. A read never starts a walk (see the module header), so
/// `unwalked` is a caller's cue to ask for one, not a promise one is coming.
#[derive(Serialize)]
pub struct PolicyPoolsResponse {
    pub policy: String,
    /// An archive exists for this policy: some pass has landed.
    pub cached: bool,
    /// What `bucket` was judged AT: the top of the archive's coverage, or the
    /// newest sighting when that is higher. Not the newest sighting alone —
    /// a policy whose pools went quiet would then judge them against their
    /// own last sighting and never call any of them stale.
    pub at_slot: u64,
    pub stale_after_slots: u64,
    pub depth_floor_lovelace: i64,
    /// Priceable first, deepest ADA side first; then off-model, stale and
    /// unusable.
    pub pools: Vec<PoolDto>,
    /// Script outputs that held the asset and that no decoder recognised —
    /// counted so an empty list is never mistaken for "there is nothing
    /// here", and CLASSIFIED, because most of them are not a gap at all. See
    /// [`UnrecognisedDto`]; the full list is `GET /policy/{p}/unrecognised`.
    pub unrecognised: UnrecognisedDto,
    /// Where the policy's walk stands, and so what the list can be trusted to
    /// say.
    pub status: WalkStatus,
    /// The archive's coverage, from its manifest. Absent until a pass lands.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub walked_from: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub walked_to: Option<u64>,
    /// `complete` | `partial` | `unrecorded`, as on `GET /policy/{p}`.
    pub completeness: &'static str,
    /// The running or last job, when this process has one for the policy.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub job: Option<PolicyJob>,
}

/// Where a policy's walk stands, as a reader of what it found needs to know.
///
/// Not a `walking: bool`: "wanted but not started", "running", "failed" and
/// "an archive exists and is being topped up" are four different things to a
/// caller deciding whether to wait, retry or trust the answer, and a boolean
/// folds them together. The job's own progress, or its error, is beside this
/// in `job`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WalkStatus {
    /// No archive, and no walk wanted: nothing is known until a refresh.
    Unwalked,
    /// No archive yet; a walk is wanted and waiting for a slot.
    Queued,
    /// No archive yet; the first walk is running.
    Walking,
    /// No archive, and the last walk failed. Its error is in `job`.
    Failed,
    /// An archive, and nothing running: the answer as of `walked_to`.
    Walked,
    /// An archive, with a top-up wanted or running: the answer as of
    /// `walked_to`, about to move.
    Refreshing,
}

/// The status, from the three things that decide it: is there an archive,
/// does the scheduler want a walk, and what did this process's last job say.
fn walk_status(cached: bool, wanted: bool, job: Option<&PolicyJob>) -> WalkStatus {
    match (cached, wanted, job) {
        (true, true, _) => WalkStatus::Refreshing,
        (true, false, _) => WalkStatus::Walked,
        (false, true, Some(PolicyJob::Running { .. })) => WalkStatus::Walking,
        (false, true, _) => WalkStatus::Queued,
        (false, false, Some(PolicyJob::Failed { .. })) => WalkStatus::Failed,
        (false, false, _) => WalkStatus::Unwalked,
    }
}

/// How many scripts `/pools` names in `unrecognised.top`. The full list is
/// `GET /policy/{p}/unrecognised`.
pub const UNRECOGNISED_TOP: usize = 10;

/// What an unrecognised script output is, judged against everything this
/// workspace can name: the DEX venue registry (`mitos_dex_decode::venue`),
/// the launchpad (`mitos_launchpad_decode`), the lock platforms
/// (`mitos_vesting_decode`) and the burn sinks (through `mitos_cohort`).
///
/// Declared in PRIORITY order — the order a list sorts by — because the kinds
/// are not equally interesting. The first two are gaps: a pool missing from
/// the table, and a script nobody has registered. The rest are KNOWN and
/// expected to hold the asset without being a pool: an order waiting for its
/// batcher, tokens locked on a lock platform, and tokens burned.
///
/// Measured on $ALIENS: classified against the DEX registry alone, a snek.fun
/// order contract (66 users, 144 outputs), the CrowdLock and snek.fun lock
/// platforms and the registered burn sink all read as unknown scripts — 202
/// "unknown" outputs, of which only 46 were.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnrecognisedKind {
    /// A REGISTERED pool contract whose output no decoder claimed: a datum
    /// shape the decoder does not read. A real gap — a pool not in the table.
    UndecodedPool,
    /// A script in no registry: perhaps a venue nobody has registered.
    UnknownScript,
    /// A registered ORDER contract — a DEX's or the launchpad's: an escrow
    /// between placement and fill. Expected; not a gap.
    Order,
    /// A lock platform (CrowdLock — the cnft.tools lock — or snek.fun's):
    /// tokens locked by their holder. Expected; not a gap.
    Lock,
    /// A registered burn sink: provably unspendable. Expected; not a gap.
    Burn,
    /// A registered airdropper (`address-registry`'s `Airdropper`): a
    /// token-drop vault handing tokens out to claimants. Its payouts are
    /// distributions the story already reads. Expected; not a gap.
    Airdrop,
}

impl UnrecognisedKind {
    /// The kind of an output at `address`, and who runs the contract when
    /// that is known: a venue, the launchpad, or a lock platform.
    ///
    /// Burn first, as `mitos_cohort::classify` orders it: provably gone
    /// outranks every claim about what a script is FOR.
    fn of(
        address: &str,
        cred: Option<&[u8; 28]>,
        registry: &mitos_registry::Registry,
    ) -> (Self, Option<String>) {
        use mitos_dex_decode::venue::{SNEK_FUN, SiteRole, site_of};
        if mitos_cohort::classify_with(address, &[], &[], registry).cohort
            == mitos_cohort::Cohort::Burn
        {
            return (UnrecognisedKind::Burn, None);
        }
        let stake = mitos_cohort::stake_cred(address);
        if let Some(site) = site_of(address, cred, stake.as_ref()) {
            return match site.role {
                SiteRole::Pool => (
                    UnrecognisedKind::UndecodedPool,
                    Some(site.venue.to_string()),
                ),
                // An order book's resting orders and its escrows hold
                // traders' assets, as an order contract does: not a gap.
                SiteRole::Order | SiteRole::Book | SiteRole::Escrow => {
                    (UnrecognisedKind::Order, Some(site.venue.to_string()))
                }
            };
        }
        let Some(cred) = cred else {
            return (UnrecognisedKind::UnknownScript, None);
        };
        if mitos_launchpad_decode::is_snek_fun_curve(cred) {
            // The bonding curve IS decoded as a pool; one that was not is the
            // same gap as any other undecoded pool.
            (UnrecognisedKind::UndecodedPool, Some(SNEK_FUN.to_string()))
        } else if mitos_launchpad_decode::is_snek_fun_order(cred) {
            (UnrecognisedKind::Order, Some(SNEK_FUN.to_string()))
        } else if mitos_vesting_decode::crowd_lock::is_crowd_lock(cred) {
            (UnrecognisedKind::Lock, Some("crowdlock".to_string()))
        } else if mitos_vesting_decode::snek_fun::is_snek_fun(cred) {
            (UnrecognisedKind::Lock, Some(SNEK_FUN.to_string()))
        } else if mitos_vesting_decode::perps_staking::is_perps_staking(cred) {
            (UnrecognisedKind::Lock, Some("perps-staking".to_string()))
        } else if let Some(drop) = airdropper(cred, registry) {
            // An airdropper whose operator nobody named carries no label — the
            // old compiled table spelled that `"Unknown"`, the authored one
            // simply omits it. Both mean the same thing here.
            let operator = drop.label.clone().filter(|label| label != "Unknown");
            (UnrecognisedKind::Airdrop, operator)
        } else {
            (UnrecognisedKind::UnknownScript, None)
        }
    }
}

/// The airdropper row for a script, when the registry has one.
pub(crate) fn airdropper<'a>(
    cred: &[u8; 28],
    registry: &'a mitos_registry::Registry,
) -> Option<&'a mitos_registry::Contract> {
    registry
        .uses(&hex::encode(cred))
        .iter()
        .find(|use_of| use_of.category == mitos_registry::Category::Airdropper)
}

/// Unrecognised outputs, by what they are — `PolicyPoolsResponse::unrecognised`.
#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct UnrecognisedDto {
    /// Every unrecognised output, once per transaction per output.
    pub outputs: usize,
    /// The same outputs by kind; they sum to `outputs`.
    pub by_kind: UnrecognisedKinds,
    /// The first [`UNRECOGNISED_TOP`] scripts, priority first: undecoded
    /// pools, unknown scripts, then orders; busiest first within a kind.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub top: Vec<UnrecognisedScriptDto>,
}

/// Unrecognised outputs per kind.
#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct UnrecognisedKinds {
    pub undecoded_pool: usize,
    pub unknown_script: usize,
    pub order: usize,
    pub lock: usize,
    pub burn: usize,
    pub airdrop: usize,
}

/// Unrecognised outputs at one script.
///
/// One entry per PAYMENT CREDENTIAL, not per address. An order script pairs
/// its credential with each user's stake key, so the same script appears
/// under one address per user — grouped by address, Splash's order script
/// alone filled eight of ten slots on $ALIENS. The credential is the script;
/// the address is only somewhere it was seen.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct UnrecognisedScriptDto {
    pub kind: UnrecognisedKind,
    /// Who runs the contract, when that is known: a DEX venue or the
    /// launchpad for a pool or order, the platform for a lock (`crowdlock`,
    /// `snek.fun`). Absent for a burn sink and an unknown script.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub venue: Option<String>,
    /// The payment credential, hex. Absent for an address that has none (not
    /// Shelley), which is then its own entry.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub credential: Option<String>,
    /// The address of the newest output, for a reader to look up.
    pub address: String,
    /// Distinct addresses the outputs sat at: the stake variants of one
    /// script.
    pub addresses: usize,
    /// Outputs seen holding the asset, one per transaction per output.
    pub outputs: usize,
    pub last_seen_slot: u64,
}

/// Every unrecognised output grouped by script and classified, in priority
/// order: kind, then most outputs, then credential and address, so the order
/// is stable.
fn unrecognised_scripts(
    rows: &[policy_archive::Observation],
    registry: &mitos_registry::Registry,
) -> Vec<UnrecognisedScriptDto> {
    struct Seen<'a> {
        kind: UnrecognisedKind,
        venue: Option<String>,
        credential: Option<String>,
        outputs: usize,
        newest: (u64, &'a str),
        addresses: HashSet<&'a str>,
    }
    let mut by: HashMap<String, Seen> = HashMap::new();
    for o in rows.iter().filter(|o| o.decoded.is_none()) {
        let cred = mitos_cohort::payment_cred(&o.address);
        let credential = cred.map(hex::encode);
        // Keyed by credential; an address with none keys on itself.
        let key = credential.clone().unwrap_or_else(|| o.address.clone());
        let seen = by.entry(key).or_insert_with(|| {
            let (kind, venue) = UnrecognisedKind::of(&o.address, cred.as_ref(), registry);
            Seen {
                kind,
                venue,
                credential,
                outputs: 0,
                newest: (0, ""),
                addresses: HashSet::new(),
            }
        });
        seen.outputs += 1;
        seen.addresses.insert(o.address.as_str());
        if (o.slot, o.address.as_str()) > seen.newest {
            seen.newest = (o.slot, o.address.as_str());
        }
    }
    let mut out: Vec<UnrecognisedScriptDto> = by
        .into_values()
        .map(|s| UnrecognisedScriptDto {
            kind: s.kind,
            venue: s.venue,
            credential: s.credential,
            address: s.newest.1.to_string(),
            addresses: s.addresses.len(),
            outputs: s.outputs,
            last_seen_slot: s.newest.0,
        })
        .collect();
    out.sort_by(|a, b| {
        a.kind
            .cmp(&b.kind)
            .then(b.outputs.cmp(&a.outputs))
            .then_with(|| a.credential.cmp(&b.credential))
            .then_with(|| a.address.cmp(&b.address))
    });
    out
}

/// Every script's outputs, in all and per kind.
fn unrecognised_totals(scripts: &[UnrecognisedScriptDto]) -> (usize, UnrecognisedKinds) {
    let mut by_kind = UnrecognisedKinds::default();
    for s in scripts {
        *match s.kind {
            UnrecognisedKind::UndecodedPool => &mut by_kind.undecoded_pool,
            UnrecognisedKind::UnknownScript => &mut by_kind.unknown_script,
            UnrecognisedKind::Order => &mut by_kind.order,
            UnrecognisedKind::Lock => &mut by_kind.lock,
            UnrecognisedKind::Burn => &mut by_kind.burn,
            UnrecognisedKind::Airdrop => &mut by_kind.airdrop,
        } += s.outputs;
    }
    (scripts.iter().map(|s| s.outputs).sum(), by_kind)
}

/// The summary `/pools` carries: totals by kind and the first scripts.
fn unrecognised_summary(mut scripts: Vec<UnrecognisedScriptDto>) -> UnrecognisedDto {
    let (outputs, by_kind) = unrecognised_totals(&scripts);
    scripts.truncate(UNRECOGNISED_TOP);
    UnrecognisedDto {
        outputs,
        by_kind,
        top: scripts,
    }
}

#[derive(Deserialize)]
pub struct UnrecognisedQuery {
    /// Only this kind's scripts. The totals are always over every kind.
    pub kind: Option<UnrecognisedKind>,
}

/// `GET /policy/{p}/unrecognised?kind=` — EVERY unrecognised script, the
/// list `/pools` summarises in its first ten.
#[derive(Serialize)]
pub struct PolicyUnrecognisedResponse {
    pub policy: String,
    pub cached: bool,
    pub status: WalkStatus,
    /// Every unrecognised output, whatever `kind` filtered.
    pub outputs: usize,
    pub by_kind: UnrecognisedKinds,
    /// Priority order, as `/pools`'s `top`; only `kind`'s when one was asked
    /// for.
    pub scripts: Vec<UnrecognisedScriptDto>,
}

pub async fn unrecognised(
    State(hub): State<Arc<PolicyHub>>,
    headers: HeaderMap,
    AxPath(policy): AxPath<String>,
    Query(q): Query<UnrecognisedQuery>,
) -> Result<Json<PolicyUnrecognisedResponse>, ApiError> {
    gate(&hub, &headers)?;
    let policy = parse_policy(&policy)?;
    let dir = hub.policy_dir(&policy);
    let manifest = archive::load_manifest(&dir).map_err(internal)?;
    let rows = match &manifest {
        Some(m) => crate::archive::read_observations(&dir, m).map_err(internal)?,
        None => Vec::new(),
    };
    let mut scripts = unrecognised_scripts(&rows, &hub.registry);
    let (outputs, by_kind) = unrecognised_totals(&scripts);
    if let Some(kind) = q.kind {
        scripts.retain(|s| s.kind == kind);
    }
    let job = hub.get(&policy);
    Ok(Json(PolicyUnrecognisedResponse {
        status: walk_status(manifest.is_some(), hub.walking(&policy), job.as_ref()),
        cached: manifest.is_some(),
        policy,
        outputs,
        by_kind,
        scripts,
    }))
}

/// The slot a pool's staleness is judged at: the top of what the archive has
/// READ, not the newest thing it SAW.
///
/// The difference is the whole point. A policy whose pools are all quiet has
/// a newest sighting that IS each pool's own last sighting, so judged there
/// none of them is ever stale, however long ago that was — while the tip
/// follower has read every block since and seen nothing. The sighting still
/// wins when it is higher, which only an archive whose coverage lags a
/// running pass's rows can produce.
fn judged_at(walked_to: Option<u64>, rows: &[policy_archive::Observation]) -> u64 {
    judged_to(walked_to, rows.iter().map(|o| o.slot).max().unwrap_or(0))
}

/// The slot a document describes: the walk's ceiling, or the newest row when
/// that is higher.
fn judged_to(walked_to: Option<u64>, newest: u64) -> u64 {
    walked_to.map_or(newest, |w| w.max(newest))
}

pub async fn pools(
    State(hub): State<Arc<PolicyHub>>,
    headers: HeaderMap,
    AxPath(policy): AxPath<String>,
) -> Result<Json<PolicyPoolsResponse>, ApiError> {
    gate(&hub, &headers)?;
    let policy = parse_policy(&policy)?;
    let dir = hub.policy_dir(&policy);
    let manifest = archive::load_manifest(&dir).map_err(internal)?;
    let rows = match &manifest {
        Some(m) => crate::archive::read_observations(&dir, m).map_err(internal)?,
        None => Vec::new(),
    };
    let view = policy_archive::view::PolicyView::from_observations(&rows);
    let walked_to = manifest.as_ref().and_then(|m| m.walk_to());
    let at = judged_at(walked_to, &rows);
    let mut table = pools_of(policy.clone(), manifest.is_some(), &view, at);
    table.unrecognised = unrecognised_summary(unrecognised_scripts(&rows, &hub.registry));
    let job = hub.get(&policy);
    table.status = walk_status(manifest.is_some(), hub.walking(&policy), job.as_ref());
    table.walked_from = manifest.as_ref().and_then(|m| m.walk_from());
    table.walked_to = walked_to;
    table.completeness = manifest
        .as_ref()
        .map_or(policy_archive::Completeness::Unrecorded, |m| {
            m.completeness()
        })
        .as_wire();
    table.job = job;
    Ok(Json(table))
}

/// The pool table, projected off the same fold the price reads.
fn pools_of(
    policy: String,
    cached: bool,
    view: &policy_archive::view::PolicyView,
    at: u64,
) -> PolicyPoolsResponse {
    use policy_archive::view::{Bucket, Projection};
    let projection = Projection::default();
    let floor = policy_archive::price::DEFAULT_FLOOR_LOVELACE;
    let mut rows: Vec<(Bucket, i64, PoolDto)> = view
        .pools()
        .map(|(key, pool)| {
            let bucket = pool.bucket(at, &projection);
            let ada_paired = pool.quote_unit.as_ref().is_some_and(|u| u.is_ada());
            let ada_side = if ada_paired {
                pool.quote.unwrap_or(0)
            } else {
                0
            };
            let dto = PoolDto {
                venue: pool.venue.clone(),
                address: key.address.clone(),
                key_policy: hex::encode(&key.key_policy),
                key_name: hex::encode(&key.key_name),
                bucket: bucket.label(),
                last_seen_slot: pool.slot,
                last_tx: hex::encode(&pool.tx_hash),
                base: pool.base.to_string(),
                quote: pool.quote.map(|q| q.to_string()),
                quote_policy: pool.quote_unit.as_ref().map(|u| hex::encode(&u.policy)),
                quote_name: pool.quote_unit.as_ref().map(|u| hex::encode(&u.name)),
                ada_paired,
                above_floor: ada_paired && ada_side >= floor,
                pricing: pool.pricing.clone(),
            };
            (bucket, ada_side, dto)
        })
        .collect();
    // Bucket order is the enum's: priced, off-model, stale, unusable. Within a
    // bucket the deepest ADA side first, then the key, so the order is stable
    // whatever order the fold's map yields.
    rows.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then(b.1.cmp(&a.1))
            .then_with(|| a.2.address.cmp(&b.2.address))
            .then_with(|| a.2.key_policy.cmp(&b.2.key_policy))
            .then_with(|| a.2.key_name.cmp(&b.2.key_name))
    });
    PolicyPoolsResponse {
        policy,
        cached,
        at_slot: at,
        stale_after_slots: projection.stale_after,
        depth_floor_lovelace: floor,
        pools: rows.into_iter().map(|(_, _, dto)| dto).collect(),
        // The count is the fold's; classifying it needs the rows, which the
        // handler has. As are the walk and coverage fields: this is the
        // table, projected off the fold, and knows nothing of jobs or
        // manifests.
        unrecognised: UnrecognisedDto {
            outputs: view.candidates(),
            ..UnrecognisedDto::default()
        },
        status: walk_status(cached, false, None),
        walked_from: None,
        walked_to: None,
        completeness: policy_archive::Completeness::Unrecorded.as_wire(),
        job: None,
    }
}

/// `GET /policy/{p}/trades` — the fold, over the newest page of movements.
///
/// This is the answer to "why does this token show lots of transfers rather
/// than dex trades": a swap is two or three transactions, and the movements
/// alone cannot say which. Folding them names fills, placements and
/// cancellations — a cancellation being `order → wallet`, which is
/// indistinguishable from an ordinary transfer unless you know the contract.
#[derive(Serialize)]
pub struct PolicyTradesResponse {
    pub policy: String,
    pub cached: bool,
    /// Movements folded to produce this.
    pub over_movements: usize,
    pub venue_events: usize,
    pub transfers: usize,
    pub fills: usize,
    pub placements: usize,
    pub cancellations: usize,
    /// Several orders into one pool. **Named and counted, never decomposed** —
    /// "the largest mover is the trader" is wrong exactly here.
    pub batched_fills: usize,
    /// Fills whose trader the venue encodes in the order contract's stake.
    pub trader_named: usize,
    /// Fills on a venue whose order contract is ONE shared address, so the
    /// trader is in the placement leg and this fill cannot name them.
    /// ⚠️ Distinct from "we could not work it out".
    pub trader_not_encoded_by_venue: usize,
}

pub async fn trades(
    State(hub): State<Arc<PolicyHub>>,
    headers: HeaderMap,
    AxPath(policy): AxPath<String>,
    Query(q): Query<FeedQuery>,
) -> Result<Json<PolicyTradesResponse>, ApiError> {
    use policy_archive::trade::{Event, Party};
    gate(&hub, &headers)?;
    let policy = parse_policy(&policy)?;
    let jobs = hub.sched.inflight_for(&policy);
    let View { archive, .. } = view(&hub, &policy, &jobs).map_err(internal)?;
    let Some(mut a) = archive else {
        return Ok(Json(PolicyTradesResponse {
            policy,
            cached: false,
            over_movements: 0,
            venue_events: 0,
            transfers: 0,
            fills: 0,
            placements: 0,
            cancellations: 0,
            batched_fills: 0,
            trader_named: 0,
            trader_not_encoded_by_venue: 0,
        }));
    };
    let limit = q.limit.unwrap_or(2_000).clamp(1, 5_000);
    let rows = a.feed_rows(limit, None).map_err(internal)?;
    // The per-launch LumpFun curves come from the observation tier — see
    // `venue_roles_for` for why a static table cannot carry them.
    let dir = hub.policy_dir(&policy);
    let observations = match archive::load_manifest(&dir).map_err(internal)? {
        Some(m) => crate::archive::read_observations(&dir, &m).map_err(internal)?,
        None => Vec::new(),
    };
    let folded =
        policy_archive::trade::fold(&rows, &crate::archive::venue_roles_for(&observations));

    let mut r = PolicyTradesResponse {
        policy,
        cached: true,
        over_movements: folded.len(),
        venue_events: 0,
        transfers: 0,
        fills: 0,
        placements: 0,
        cancellations: 0,
        batched_fills: 0,
        trader_named: 0,
        trader_not_encoded_by_venue: 0,
    };
    for f in &folded {
        let e = &f.event;
        match e {
            Event::Fill { party, .. } => {
                r.fills += 1;
                match party {
                    Party::Stake(_) | Party::Wallet(_) => r.trader_named += 1,
                    Party::NotEncodedByVenue => r.trader_not_encoded_by_venue += 1,
                    Party::Ambiguous => {}
                }
            }
            Event::Placement { .. } => r.placements += 1,
            Event::Cancellation { .. } => r.cancellations += 1,
            Event::BatchedFill { .. } => r.batched_fills += 1,
            Event::Transfer | Event::Moved { .. } => r.transfers += 1,
        }
    }
    r.venue_events = r.over_movements - r.transfers;
    Ok(Json(r))
}

/// `GET /policy/{p}/supply` — the archive reconciled against ITSELF, plus what
/// the policy IS.
///
/// Both sides come out of the same file, so this needs no second source. The
/// **sign** of the gap is the whole check: positive is a source the walk has
/// not descended to (normal on a partial archive, damning on a complete one),
/// negative is supply minted that reached nobody (impossible at any
/// completeness).
#[derive(Serialize)]
pub struct PolicySupplyResponse {
    pub policy: String,
    pub cached: bool,
    pub completeness: &'static str,
    /// `Σ net_mint`, counted once per `(transaction, unit)`.
    pub minted: i64,
    /// `Σ amount` over every party row.
    pub moved: i64,
    /// `balanced` | `below-floor` | `failed`.
    pub verdict: &'static str,
    /// Outstanding supply, when the verdict is not `balanced`.
    pub gap: i64,
    /// Units contributing to that gap.
    pub gap_units: usize,
    /// Why a failure is a failure rather than a coverage number.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub because: Option<&'static str>,
    /// `fungible` | `collection` | `mixed` | `unknown` — what the units ARE,
    /// which decides whether a cohort band or a cascade even means anything.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub class: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub units_seen: Option<u64>,
    /// Where `minted`/`moved` came from, and therefore whether the total is
    /// final.
    ///
    /// ⚠️ Omitted for the normal case: a reader MUST treat an absent field as
    /// `snapshot`. `tail` means rows above the last complete Mithril chunk
    /// were counted — a token launched since the last snapshot has its ENTIRE
    /// history there, so the immutable-only answer would be `minted: 0` and
    /// the site would draw a zero market cap until the next weekly refresh.
    #[serde(skip_serializing_if = "crate::archive::SupplyBasis::is_snapshot")]
    pub basis: crate::archive::SupplyBasis,
}

pub async fn supply(
    State(hub): State<Arc<PolicyHub>>,
    headers: HeaderMap,
    AxPath(policy): AxPath<String>,
) -> Result<Json<PolicySupplyResponse>, ApiError> {
    gate(&hub, &headers)?;
    let policy = parse_policy(&policy)?;
    Ok(Json(supply_of(&hub, policy).map_err(internal)?))
}

/// The supply reconciliation. Split out for [`live`] — see [`price_of`].
fn supply_of(hub: &PolicyHub, policy: String) -> anyhow::Result<PolicySupplyResponse> {
    use policy_archive::supply::Verdict;
    let jobs = hub.sched.inflight_for(&policy);
    let View { archive, .. } = view(hub, &policy, &jobs)?;
    let Some(mut a) = archive else {
        return Ok(PolicySupplyResponse {
            policy,
            cached: false,
            completeness: policy_archive::Completeness::Unrecorded.as_wire(),
            minted: 0,
            moved: 0,
            verdict: "balanced",
            gap: 0,
            gap_units: 0,
            because: None,
            class: None,
            units_seen: None,
            basis: crate::archive::SupplyBasis::Snapshot,
        });
    };
    let completeness = a.manifest.completeness();
    let profile = a.manifest.profile.clone();
    let current = a.reconcile_current(policy_archive::Diagnose::Totals)?;
    let r = current.reconciler;
    let balances = r.balances();
    let (verdict, gap, gap_units, because) = match r.verdict(completeness) {
        Verdict::Balanced => ("balanced", 0, 0, None),
        Verdict::BelowFloor { gap, units } => ("below-floor", gap, units, None),
        Verdict::Failed { offenders, because } => (
            "failed",
            offenders.iter().map(|b| b.gap()).sum(),
            offenders.len(),
            Some(because.as_wire()),
        ),
    };
    Ok(PolicySupplyResponse {
        policy,
        cached: true,
        completeness: completeness.as_wire(),
        minted: balances.iter().map(|b| b.minted).sum(),
        moved: balances.iter().map(|b| b.moved).sum(),
        verdict,
        gap,
        gap_units,
        because,
        class: profile.as_ref().map(|p| p.class().as_str()),
        units_seen: profile.as_ref().map(|p| p.units_seen),
        basis: current.basis,
    })
}

/// How many pools landed in each of [`policy_archive::view::Bucket`]'s four
/// outcomes.
///
/// # ⚠️ `unusable` is the one the price CANNOT report
///
/// [`PolicyPriceResponse`] names `unresolved`, `unpriceable` and `stale`
/// precisely so a reader can see liquidity that is deliberately not counted —
/// and then silently drops the fourth category, because a pool with no
/// measurable far side never enters a `Spot` at all.
///
/// MEASURED: $PERP has two Splash pools whose pair no decoder could name. The
/// archive CLI shows them (`·`, `PAIR UNNAMED`); every wire dropped them
/// entirely. They hold no ADA, so nothing is being hidden today — but "we see
/// a pool and cannot read it" is a finding, and the rule in this crate is that
/// a finding is reported rather than filtered.
#[derive(Serialize, Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BucketTally {
    /// Summed into the price.
    pub priced: usize,
    /// Real reserves under a model this crate does not evaluate.
    pub off_model: usize,
    /// Last seen beyond the staleness horizon.
    pub stale: usize,
    /// Seen, and nothing summable about it.
    pub unusable: usize,
}

/// One policy's whole live document, from ONE fold at ONE moment.
///
/// # ⚠️ Why this exists rather than two calls
///
/// `PolicyDo` used to read `/price` and then `/supply` and stitch the two into
/// a document that CLAIMS to describe one instant. They are separate reads of
/// a live archive with separate ceilings — `/price` is bounded by the newest
/// OBSERVATION and `/supply` by the newest MOVEMENT — so `cap = supply × price`
/// could multiply two different moments together, and `at_slot` named only one
/// of them.
///
/// That is the same class of error the whole view exists to end, one layer up:
/// a document assembled from independently-derived parts is a document nobody
/// can date. Here the reads happen once, in one request, and `at_slot` is
/// theirs jointly.
///
/// It is also half the work: both routes re-read the archive from disk, which
/// on $NIKEPIG is 264,016 observation rows.
/// # ⚠️ EACH HALF FAILS ON ITS OWN
///
/// Combining two routes must not combine their failures. The two-call version
/// this replaces kept whichever half answered — a broken observations file cost
/// the price and left the supply — and collapsing that into one `?` would have
/// traded a narrow correctness win for a wider outage.
///
/// So both are `Option`, and [`Self::unreadable`] says which failed and why.
/// That is strictly more than the caller had before: two non-200s carried no
/// reason at all.
#[derive(Serialize)]
pub struct PolicyLiveResponse {
    pub policy: String,
    /// The observation ceiling — what `price` is dated by, and therefore the
    /// document's date. `0` when the price could not be read.
    pub at_slot: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price: Option<PolicyPriceResponse>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supply: Option<PolicySupplyResponse>,
    pub pools: BucketTally,
    /// Σ held at registered burn sinks — units that exist on chain and can
    /// never move.
    ///
    /// ⚠️ **The denominator of the market cap should be `minted − burned`**,
    /// which is what every aggregator quotes. MEASURED on $PERP: we said
    /// 227,089 ₳ against Bending's 196.26K, and the whole 15.7% was
    /// 133,632,385 units at `$burnsnek`.
    pub burned: String,
    /// `supply.minted − burned`. Absent when supply could not be read.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub circulating: Option<String>,
    /// Volume, changes, all-time high and low — everything time-based, from
    /// one fold of the series.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stats: Option<StatsDto>,
    /// What could not be read, and why. Empty when both halves answered.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub unreadable: Vec<String>,
}

/// The time-based statistics, from the series.
///
/// ⚠️ Every `change_*` is `Option` and **absent means the series does not reach
/// back that far** — never 0%. "Unchanged over 30 days" and "this token is
/// three days old" are different statements and a reader acts differently on
/// them.
#[derive(Serialize)]
pub struct StatsDto {
    /// Lovelace per RAW unit.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub spot: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub change_1h: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub change_24h: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub change_7d: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub change_30d: Option<f64>,
    pub volume_24h_lovelace: i64,
    pub trades_24h: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub high: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub high_unix: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub low: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub low_unix: Option<u64>,
    /// How much series there is — the honest bound on everything above.
    pub points: usize,
    pub trades: usize,
    /// Trades seen before any price existed, so they could not be valued. A
    /// volume figure missing trades says so rather than looking small.
    pub unvalued: u64,
}

impl From<policy_archive::series::Stats> for StatsDto {
    fn from(s: policy_archive::series::Stats) -> Self {
        StatsDto {
            spot: s.spot,
            change_1h: s.change_1h,
            change_24h: s.change_24h,
            change_7d: s.change_7d,
            change_30d: s.change_30d,
            volume_24h_lovelace: s.volume_24h_lovelace,
            trades_24h: s.trades_24h,
            high: s.high.map(|p| p.spot),
            high_unix: s.high.map(|p| p.unix),
            low: s.low.map(|p| p.spot),
            low_unix: s.low.map(|p| p.unix),
            points: s.points,
            trades: s.trades,
            unvalued: s.unvalued,
        }
    }
}

/// `GET /policy/{p}/live` — the whole document, one read.
pub async fn live(
    State(hub): State<Arc<PolicyHub>>,
    headers: HeaderMap,
    AxPath(policy): AxPath<String>,
) -> Result<Json<PolicyLiveResponse>, ApiError> {
    use policy_archive::view::Bucket;
    gate(&hub, &headers)?;
    let policy = parse_policy(&policy)?;
    let mut unreadable: Vec<String> = Vec::new();

    let priced = match price_of(&hub, policy.clone()) {
        Ok(ok) => Some(ok),
        Err(e) => {
            tracing::warn!("policy {policy} live: price unreadable: {e:#}");
            unreadable.push(format!("price: {e:#}"));
            None
        }
    };
    let supply = match supply_of(&hub, policy.clone()) {
        Ok(ok) => Some(ok),
        Err(e) => {
            tracing::warn!("policy {policy} live: supply unreadable: {e:#}");
            unreadable.push(format!("supply: {e:#}"));
            None
        }
    };

    let pools = match &priced {
        Some((price, view)) => {
            let counts = view.buckets(price.at_slot, &policy_archive::view::Projection::default());
            let n = |b: Bucket| counts.get(&b).copied().unwrap_or(0);
            BucketTally {
                priced: n(Bucket::Priced),
                off_model: n(Bucket::OffModel),
                stale: n(Bucket::Stale),
                unusable: n(Bucket::Unusable),
            }
        }
        None => BucketTally::default(),
    };
    // ⚠️ CACHED, and now built from ONE decode — see `live_folds`. This
    // document is rebuilt by every policy DO every 150 s and both of these are
    // whole-history folds, so they are memoised against the archive's
    // `updated_unix` and recomputed only when the archive has actually moved.
    //
    // Fail-soft: a burn total we could not compute is 0 and `circulating`
    // falls back to `minted`, which is the figure we published before this
    // existed — never a failed document.
    let (burned, stats) = match live_folds(&hub, &policy) {
        Ok((fold, series)) => (
            burn_split(&fold, &hub.registry).0,
            Some(StatsDto::from(series.stats(crate::reverse::now_unix()))),
        ),
        Err(e) => {
            tracing::warn!("policy {policy} live: history folds unreadable: {e:#}");
            unreadable.push(format!("burned, stats: {e:#}"));
            (0, None)
        }
    };
    let circulating = supply
        .as_ref()
        .map(|s| (s.minted - burned).max(0).to_string());

    let price = priced.map(|(p, _)| p);
    Ok(Json(PolicyLiveResponse {
        policy,
        at_slot: price.as_ref().map(|p| p.at_slot).unwrap_or(0),
        price,
        supply,
        pools,
        burned: burned.to_string(),
        circulating,
        stats,
        unreadable,
    }))
}

/// One party's holding.
#[derive(Serialize)]
pub struct HolderDto {
    /// Stake credential hex, or the bech32 address where there is no stake
    /// part. The key a caller resolves a handle against.
    pub key: String,
    /// One address this party used — NOT a claim that it is the only one.
    pub address: String,
    /// ⚠️ A STRING. Balances exceed 2^53 on tokens with many decimals, and a
    /// JS number would round them silently — the same reason the story stream
    /// is postcard.
    pub amount: String,
    pub movements: u32,
    pub addresses: u32,
    /// What `address-registry` calls this address — "burn address", a venue, a
    /// contract. The ONLY thing that can name a script, which is exactly what
    /// the interesting holdings are.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// A registered burn sink: units that exist on chain and can never move.
    pub burn_sink: bool,
    /// What kind of holder this is, from `classify_holder` — the same call the
    /// summary folded, so a row read here and a row read there cannot disagree
    /// about what a party IS.
    ///
    /// ⚠️ Not derivable from `label` or `burn_sink`: a burn sink is one role of
    /// six, and a venue, a lock, a staking site and an unnamed contract are all
    /// `label: None`.
    pub role: policy_archive::summary::Role,
    /// Units of an ADA pool's reserve this party's LP share accounts for.
    ///
    /// ⚠️ **ADDITIVE** to [`HolderDto::amount`], not a part of it: the pool's
    /// reserve sits in the pool's own row, so a provider's balance has never
    /// included this. Non-zero only where the pool's LP policy has its own
    /// walked archive — see the summary's `segmentation.lp.status`.
    pub lp_amount: String,
    /// Units locked on this party's behalf by a vesting address.
    ///
    /// ⚠️ A **SUBSET** of [`HolderDto::amount`], not a separate pile: a
    /// CrowdLock address delegates to its owner's stake credential, so the
    /// holder fold already counts the locked units in the row. `free = amount −
    /// vested`.
    pub vested: String,
}

/// `GET /policy/{p}/holders` — who holds it.
///
/// # ⚠️ Why this route had to exist
///
/// There was no way to ask an ARCHIVE who holds a token. The only holder table
/// in the estate reads the per-policy sqlite database — the database being
/// retired — so the question that settles a supply disagreement was the one
/// the sqlite-free path could not answer.
///
/// MEASURED: $PERP reconciles at `Σ net_mint = 1,000,000,000` with one mint and
/// **zero burns**, while aggregators quote 866.37M. The 133.63M difference is
/// parked at `$burnsnek`, a trusted burn sink — units that exist on chain, so
/// we count them, and can never move, so nobody else does.
#[derive(Serialize)]
pub struct PolicyHoldersResponse {
    pub policy: String,
    pub holders: Vec<HolderDto>,
    /// Σ of every positive balance, as a string.
    ///
    /// ⚠️ Compare against `/supply`'s `minted`: they agree only when every unit
    /// is attributed, and a gap measures how much of the supply this table
    /// cannot place.
    pub held: String,
    /// Σ held at registered burn sinks, over EVERY holder rather than the
    /// returned page — see the handler.
    pub burned: String,
    /// `held − burned`: supply that can actually move, and the figure other
    /// sites quote as the market cap's denominator.
    pub circulating: String,
    /// Distinct parties with a positive balance — the honest holder count,
    /// before any `limit` is applied to the list.
    pub parties: usize,
    /// True when more parties cleared `min` than the returned page carries.
    ///
    /// A caller that asked for a floor must not read a full page as complete:
    /// a truncated threshold list under-counts the role it is driving, and the
    /// difference is invisible in the rows themselves.
    pub truncated: bool,
    /// Movement rows folded.
    pub rows: u64,
    /// Parties whose balance came out NEGATIVE — impossible on chain, so a
    /// count of inbound movements the archive is missing rather than a
    /// rounding curiosity.
    pub negative: usize,
    /// The archive's IMMUTABLE coverage ceiling this table was folded at.
    /// Compare like-for-like with `/summary`'s `immutable_to`: a difference is
    /// a different archive, not a different arithmetic.
    pub immutable_to: u64,
    /// When the archive was last written. Display only; the slot is the key.
    pub updated_unix: u64,
}

/// The holder table, memoised against the archive's own `updated_unix`.
///
/// See [`PolicyHub::holders`] for why this is cached at all.
fn holders_of(hub: &PolicyHub, policy: &str) -> anyhow::Result<policy_archive::holders::Fold> {
    let dir = hub.policy_dir(policy);
    // The version we would be answering for. A manifest that cannot be read is
    // an empty archive, not an error: the policy may simply never have been
    // walked.
    let version = archive::load_manifest(&dir)?
        .map(|m| m.updated_unix)
        .unwrap_or(0);
    if let Some((at, fold)) = hub.holders.lock().expect("holders cache").get(policy)
        && *at == version
    {
        return Ok(fold.clone());
    }
    let fold = crate::archive::build_holders(&dir)?.unwrap_or(policy_archive::holders::Fold {
        holders: Vec::new(),
        held: 0,
        rows: 0,
        negative: 0,
    });
    hub.holders
        .lock()
        .expect("holders cache")
        .insert(policy.to_string(), (version, fold.clone()));
    Ok(fold)
}

/// Whether the archive's coverage reaches continuously down to `settled_to`.
///
/// ⚠️ This guard is the difference between "the tail continues where the
/// artefact stopped" and "there is a stretch the artefact never saw and no
/// pass holds". The second fails SILENTLY: folding above the boundary returns
/// a shorter series with no error, and every volume figure reads low.
///
/// ⚠️ EVERY pass is considered, not just the volatile ones. Rows above the
/// boundary can arrive in an immutable pass too — a walk lands them, and the
/// artefact is only rewritten once that walk completes.
fn tail_is_continuous(manifest: &archive::Manifest, settled_to: u64) -> bool {
    manifest
        .passes
        .iter()
        .filter(|p| p.ceiling > settled_to)
        .map(|p| p.floor)
        .min()
        // Nothing reaches above the boundary: there is no tail to fold, so any
        // boundary is continuous with it.
        .is_none_or(|floor| floor <= settled_to + 1)
}

/// The holder table and the price series — from ONE decode of the archive.
///
/// ⚠️ One, not two. Both are whole-history folds and both are cached against
/// the archive's `updated_unix`, so they go stale TOGETHER; each used to open
/// the archive and decode every movement on its own, which on the widest
/// archive here was two passes over 38 MB of parquet for a single `/live`.
/// [`crate::archive::PolicyArchive::all_movements`] is what makes the sharing
/// real, and it is why `holders_from`/`series_from` exist beside the
/// `build_*` pair the other routes still use.
fn live_folds(
    hub: &PolicyHub,
    policy: &str,
) -> anyhow::Result<(
    policy_archive::holders::Fold,
    Arc<policy_archive::series::Series>,
)> {
    let dir = hub.policy_dir(policy);
    let manifest = archive::load_manifest(&dir)?;
    // Two different keys, and they answer different questions.
    //
    // `version` (`updated_unix`) invalidates the IN-MEMORY folds: a balance
    // moves whenever the tail moves, so the holder table really is stale every
    // 300 s. `immutable` invalidates the WRITTEN series, which knows about the
    // tail only through `settled_to` and is continued on read — keying that on
    // `updated_unix` made it stale every five minutes for no reason.
    let version = manifest.as_ref().map(|m| m.updated_unix).unwrap_or(0);
    let immutable = manifest
        .as_ref()
        .map(crate::archive::immutable_to)
        .unwrap_or(0);

    let held = hub
        .holders
        .lock()
        .expect("holders cache")
        .get(policy)
        .filter(|(at, _)| *at == version)
        .map(|(_, fold)| fold.clone());
    let series = hub
        .series
        .lock()
        .expect("series cache")
        .get(policy)
        .filter(|(at, _)| *at == version)
        .map(|(_, s)| Arc::clone(s));
    if let (Some(held), Some(series)) = (held, series) {
        return Ok((held, series));
    }

    let written = match crate::archive::read_series(&dir, immutable) {
        Ok(carry) => carry,
        Err(e) => {
            tracing::warn!(
                policy,
                error = %format!("{e:#}"),
                "policy: series artifact unreadable, folding instead"
            );
            None
        }
    };
    let written_holders = match crate::archive::read_holders(&dir, immutable) {
        Ok(file) => file,
        Err(e) => {
            tracing::warn!(
                policy,
                error = %format!("{e:#}"),
                "policy: holders artifact unreadable, folding instead"
            );
            None
        }
    };

    let (held, series) = match crate::archive::History::open(&dir)? {
        Some(mut h) => {
            // ⚠️ The WRITTEN artifacts carry the IMMUTABLE archive only, and
            // `read_series`/`read_holders` refuse one whose boundary is anywhere
            // else. The volatile tail is folded HERE, from the live files,
            // because it is replaced whole on every refresh: a carry that
            // included it is a snapshot of rows the next refresh may not have.
            // See `archive::write_derived`.
            //
            // A GAP would be silent — see `tail_series`. If the archive's
            // coverage does not reach from the boundary to the tail, folding
            // above the boundary drops every row in between, so the whole
            // archive is folded and nothing is written: there is no boundary a
            // later tail fold could resume from.
            let continuous = manifest
                .as_ref()
                .is_some_and(|m| tail_is_continuous(m, immutable));

            let series = match (&manifest, written.filter(|_| continuous)) {
                (Some(m), Some(carry)) => crate::archive::tail_series(&mut h, &dir, m, &carry)?,
                (Some(m), None) if continuous => {
                    let observations = crate::archive::read_observations_upto(&dir, m, immutable)?;
                    let carry =
                        crate::archive::immutable_carry_from(&mut h, &observations, immutable)?;
                    // ⚠️ Record the fold that just happened. The publisher
                    // rewrites this when a walk lands; writing it here is what
                    // covers a box that has just restarted and a reader on a
                    // policy nothing else is publishing. A failure is the next
                    // reader's fold, not this one's error.
                    if let Err(e) = crate::archive::store_series(&dir, immutable, &carry) {
                        tracing::warn!(
                            policy,
                            error = %format!("{e:#}"),
                            "policy: series artifact not written"
                        );
                    }
                    // ⚠️ The carry is the IMMUTABLE half; the answer is the
                    // whole archive. Continue it through the tail — the same
                    // fold the artifact path takes above.
                    crate::archive::tail_series(&mut h, &dir, m, &carry)?
                }
                (Some(m), _) => {
                    let observations = crate::archive::read_observations(&dir, m)?;
                    crate::archive::carry_from(&mut h, &observations)?.series
                }
                (None, _) => policy_archive::series::Series::default(),
            };

            let held = match (&manifest, written_holders.filter(|_| continuous)) {
                // The published table, continued through the same tail.
                (Some(_), Some(file)) => {
                    crate::archive::holders_tail(&mut h, &file.carry, file.settled_to)?
                }
                (Some(_), None) if continuous => {
                    let carry = crate::archive::immutable_holders_carry_from(&mut h)?;
                    if let Err(e) =
                        crate::archive::store_holders(&dir, immutable, immutable, &carry)
                    {
                        tracing::warn!(
                            policy,
                            error = %format!("{e:#}"),
                            "policy: holders artifact not written"
                        );
                    }
                    // ⚠️ The carry is the IMMUTABLE half; the answer is the
                    // whole archive. Continue it through the tail — the same
                    // fold the artifact path takes above.
                    crate::archive::holders_tail(&mut h, &carry, immutable)?
                }
                // No boundary can be trusted: fold the whole archive and write
                // nothing. `holders_of` reaches the same answer the same way.
                _ => crate::archive::holders_from(&mut h)?,
            };
            (held, Arc::new(series))
        }
        None => (
            policy_archive::holders::Fold {
                holders: Vec::new(),
                held: 0,
                rows: 0,
                negative: 0,
            },
            Arc::new(policy_archive::series::Series::default()),
        ),
    };

    hub.holders
        .lock()
        .expect("holders cache")
        .insert(policy.to_string(), (version, held.clone()));
    hub.series
        .lock()
        .expect("series cache")
        .insert(policy.to_string(), (version, Arc::clone(&series)));
    Ok((held, series))
}

/// Warm the per-policy folds a reader would otherwise pay for.
///
/// Called by the tip after it writes a tail — the one place that already knows
/// "this policy's archive moved". The caches are keyed on `updated_unix`, so
/// this rebuilds exactly the entries the change invalidated, and the artefacts
/// turn each rebuild into a boundary plus the tail rather than a whole-archive
/// fold.
///
/// ⚠️ This must stay O(new rows). The tip writes a tail for most policies every
/// cycle, so anything proportional to the archive here would put the whole
/// archive's fold back into the 300 s window — which is what took the cycle
/// from 155 s to 236 s once already.
pub(crate) fn warm(hub: &PolicyHub, policy: &str) {
    // An optimisation: a failure here is the next reader's cost, not an error.
    if let Err(e) = live_folds(hub, policy) {
        tracing::debug!(policy, error = %format!("{e:#}"), "tip: fold warm failed");
    }
    if let Err(e) = view_of(hub, policy) {
        tracing::debug!(policy, error = %format!("{e:#}"), "tip: view warm failed");
    }
}

/// Σ held at registered burn sinks, and what that leaves circulating.
///
/// ⚠️ **By payment CREDENTIAL, never by address.** A sink is a property of the
/// SCRIPT — `$PERP` and `$Aliens` send to the same one — so it is registered as
/// a `CredentialEntry`. `lookup_address_match` does not see it: asked about
/// `$burnsnek` it returned nothing while happily naming venue addresses, which
/// reported `burned: 0` on a token whose sink holds 13.4% of supply.
fn burn_split(
    fold: &policy_archive::holders::Fold,
    registry: &mitos_registry::Registry,
) -> (i64, i64) {
    let burned: i64 = fold
        .holders
        .iter()
        .filter(|h| is_burn_sink(&h.address, registry))
        .map(|h| h.amount)
        .sum();
    (burned, fold.held - burned)
}

/// Unix seconds, for the read timestamps [`PolicyHub::touch`] records.
fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Is this address a registered burn sink?
fn is_burn_sink(address: &str, registry: &mitos_registry::Registry) -> bool {
    let Some((pay, _)) = policy_archive::trade::address_parts(address) else {
        return false;
    };
    registry
        .uses(&pay)
        .iter()
        .any(|use_of| use_of.category == mitos_registry::Category::Burn)
}

pub async fn holders(
    State(hub): State<Arc<PolicyHub>>,
    headers: HeaderMap,
    AxPath(policy): AxPath<String>,
    Query(q): Query<HoldersQuery>,
) -> Result<Json<PolicyHoldersResponse>, ApiError> {
    gate(&hub, &headers)?;
    let policy = parse_policy(&policy)?;
    let dir = hub.policy_dir(&policy);
    let manifest = crate::archive::load_manifest(&dir).map_err(internal)?;
    let immutable_to = manifest
        .as_ref()
        .map(crate::archive::immutable_to)
        .unwrap_or(0);
    let updated_unix = manifest.as_ref().map(|m| m.updated_unix).unwrap_or(0);
    let fold = holders_of(&hub, &policy).map_err(internal)?;
    // ⚠️ `parties` is taken BEFORE the limit. A truncated list that also
    // reported a truncated count would make a policy look concentrated
    // precisely because the caller asked for a short list.
    let parties = fold.holders.len();
    let limit = q.limit.unwrap_or(50).clamp(1, 2_000);
    // A floor, not a page size. Parsed rather than defaulted: a typo in `min`
    // silently returning every holder would look like a token whose whole
    // supply is above the threshold.
    let min = match q.min.as_deref() {
        Some(raw) => raw.trim().parse::<i128>().map_err(|_| {
            ApiError(
                StatusCode::BAD_REQUEST,
                format!("min must be an integer amount in raw units, got {raw:?}"),
            )
        })?,
        None => 0,
    };

    // ⚠️ Totalled over EVERY holder, then the list is truncated — never the
    // other way round. A sink ranked below the limit would otherwise drop out
    // and `circulating` would depend on the page size, which is not a number.
    let (burned, circulating) = burn_split(&fold, &hub.registry);

    // The tip decomposition is the summary's, not a second fold of the archive:
    // `/summary` serves the same facts, and a provider or a lock read here must
    // not disagree with the one read there. A summary folded before the
    // decomposition existed simply has none, and every row reports zero.
    let segmentation = crate::archive::read_summary(&dir)
        .ok()
        .flatten()
        .map(|s| s.segmentation)
        .unwrap_or_default();
    let lp_by_key: HashMap<&str, u64> = segmentation
        .lp
        .as_ref()
        .map(|lp| {
            lp.providers
                .iter()
                .map(|p| (p.key.as_str(), p.amount))
                .collect()
        })
        .unwrap_or_default();
    let vested_by_key: HashMap<&str, u64> = segmentation
        .vests
        .iter()
        .map(|v| (v.key.as_str(), v.amount))
        .collect();
    // A lock script that does NOT delegate is keyed by its own ADDRESS in the
    // holder fold while the vest scan names the owner's credential. The same
    // fallback `Summary::apply_segmentation` uses: this endpoint folds its own
    // table (it can hold more parties than `Summary.top`), so it cannot take
    // the joined rows wholesale.
    let vested_by_lock: HashMap<&str, u64> = segmentation
        .vests
        .iter()
        .flat_map(|v| v.locks.iter())
        .fold(HashMap::new(), |mut out, lock| {
            *out.entry(lock.lock_address.as_str()).or_default() += lock.amount;
            out
        });

    let matching: Vec<_> = fold
        .holders
        .into_iter()
        .filter(|h| i128::from(h.amount.max(0)) >= min)
        .collect();
    // Computed from the FLOOR's matches, not from `parties`: the question is
    // "did this list carry every holder at or above the floor", and only the
    // filtered rows can answer it.
    let truncated = matching.len() > limit;

    let out: Vec<HolderDto> = matching
        .into_iter()
        .take(limit)
        .map(|h| {
            let cred = policy_archive::trade::address_parts(&h.address).map(|(pay, _)| pay);
            // The exact address first, then the credential: jpg.store's sale
            // and offer are one script under two forms, and only the address
            // tells them apart.
            let label = hub
                .registry
                .at_address(&h.address)
                .map(|(_, use_of)| crate::address_registry::label(use_of))
                .or_else(|| {
                    cred.as_deref()
                        .and_then(|cred| hub.registry.uses(cred).first())
                        .map(crate::address_registry::label)
                });
            // Clamped to the row, so `free = amount − vested` cannot wrap on a
            // lock observation that outlived its units.
            let vested = vested_by_key
                .get(h.key.as_str())
                .copied()
                .or_else(|| vested_by_lock.get(h.address.as_str()).copied())
                .unwrap_or(0)
                .min(u64::try_from(h.amount).unwrap_or(0));
            // WHAT, never WHO — the same classification the summary folded, so
            // this endpoint and `/summary` cannot label one party two ways.
            let (role, _) = crate::archive::classify_holder(&h.address, &hub.registry);
            HolderDto {
                burn_sink: is_burn_sink(&h.address, &hub.registry),
                role,
                lp_amount: lp_by_key
                    .get(h.key.as_str())
                    .copied()
                    .unwrap_or(0)
                    .to_string(),
                vested: vested.to_string(),
                key: h.key,
                address: h.address,
                amount: h.amount.to_string(),
                movements: h.movements,
                addresses: h.addresses,
                label,
            }
        })
        .collect();

    Ok(Json(PolicyHoldersResponse {
        policy,
        holders: out,
        held: fold.held.to_string(),
        burned: burned.to_string(),
        circulating: circulating.to_string(),
        parties,
        truncated,
        rows: fold.rows,
        negative: fold.negative,
        immutable_to,
        updated_unix,
    }))
}

#[derive(Deserialize)]
pub struct HoldersQuery {
    pub limit: Option<usize>,
    /// A FLOOR, in raw units: only parties at or above it are returned.
    ///
    /// Distinct from `limit`, which is a page. A caller asking "everyone at or
    /// above 1M" needs to know whether the list it got is all of them, which is
    /// what `truncated` answers.
    pub min: Option<String>,
}

/// One party's held-through reading.
#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct HeldThroughDto {
    /// The same key `/holders` serves: stake credential hex, or the bech32 address where there is
    /// no stake part.
    pub key: String,
    /// Raw units at the reading: wallet balance plus live staking and lock positions (CrowdLock
    /// excluded — it already sits under the owner's key). ⚠️ A STRING, as `/holders`' amounts are.
    pub now: String,
    /// One per entry in the response's `days`, same order: raw units held THROUGHOUT the window
    /// ending at `at_unix` — the wallet's lowest balance inside it, plus every position opened at
    /// or before its start. Never more than `now`.
    pub held: Vec<String>,
    /// The part of `now` that sits in staking or lock positions rather than the wallet.
    pub positioned: String,
}

/// `GET /policy/{p}/held-through` — what each holder held throughout the days before the reading.
#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct PolicyHeldThroughResponse {
    pub policy: String,
    /// The window lengths, in days, in the order every row's `held` follows.
    pub days: Vec<u64>,
    /// Unix seconds every window ends at: the archive's `updated_unix`, so the table is a pure
    /// function of the archive and a caller can see how fresh it is.
    pub at_unix: u64,
    pub holders: Vec<HeldThroughDto>,
    /// Parties in the whole table, BEFORE any `key` filter.
    pub parties: usize,
    /// The archive's IMMUTABLE coverage ceiling.
    pub immutable_to: u64,
    /// When the archive was last written — equal to `at_unix`.
    pub updated_unix: u64,
}

/// The Perps maturity schedule: units held 8 days count in full, 4 days at 75%.
const HELD_THROUGH_DEFAULT_DAYS: [u64; 2] = [4, 8];
/// More windows than a maturity rule needs is a caller enlarging the cache key for nothing.
const HELD_THROUGH_MAX_WINDOWS: usize = 4;
const HELD_THROUGH_MAX_DAYS: u64 = 365;
/// Distinct (policy, windows) entries kept before the cache is cleared.
const HELD_THROUGH_CACHE_ENTRIES: usize = 32;

/// The query: `days` and `key`, each repeatable or comma-separated.
#[derive(Debug, PartialEq, Eq)]
struct HeldThroughQuery {
    days: Vec<u64>,
    /// Empty means every holder.
    keys: HashSet<String>,
}

fn parse_held_through_query(pairs: &[(String, String)]) -> Result<HeldThroughQuery, ApiError> {
    let bad = |msg: String| ApiError(StatusCode::BAD_REQUEST, msg);
    let mut days = Vec::new();
    let mut keys = HashSet::new();
    for (name, value) in pairs {
        let parts = value.split(',').map(str::trim).filter(|v| !v.is_empty());
        match name.as_str() {
            "days" => {
                for part in parts {
                    let d: u64 = part
                        .parse()
                        .map_err(|_| bad(format!("days must be whole days, got {part:?}")))?;
                    if d == 0 || d > HELD_THROUGH_MAX_DAYS {
                        return Err(bad(format!(
                            "days must be 1..={HELD_THROUGH_MAX_DAYS}, got {d}"
                        )));
                    }
                    days.push(d);
                }
            }
            "key" => keys.extend(parts.map(str::to_string)),
            // Unknown parameters are refused rather than ignored: a misspelt `day=4` silently
            // answering the default windows would be read as the asked-for ones.
            other => return Err(bad(format!("unknown parameter {other:?}"))),
        }
    }
    if days.is_empty() {
        days = HELD_THROUGH_DEFAULT_DAYS.to_vec();
    }
    if days.len() > HELD_THROUGH_MAX_WINDOWS {
        return Err(bad(format!(
            "at most {HELD_THROUGH_MAX_WINDOWS} windows, got {}",
            days.len()
        )));
    }
    Ok(HeldThroughQuery { days, keys })
}

/// The response body for a table — filtered to `keys` when any are given.
fn held_through_response(
    policy: String,
    days: Vec<u64>,
    table: &archive::HeldThroughTable,
    keys: &HashSet<String>,
    immutable_to: u64,
    updated_unix: u64,
) -> PolicyHeldThroughResponse {
    let holders = table
        .rows
        .iter()
        .filter(|row| keys.is_empty() || keys.contains(&row.key))
        .map(|row| HeldThroughDto {
            key: row.key.clone(),
            now: row.now.to_string(),
            held: row.held.iter().map(i64::to_string).collect(),
            positioned: row.positioned.to_string(),
        })
        .collect();
    PolicyHeldThroughResponse {
        policy,
        days,
        at_unix: table.at_unix,
        holders,
        parties: table.rows.len(),
        immutable_to,
        updated_unix,
    }
}

/// The held-through table at the archive's `updated_unix`, memoised against it.
fn held_through_of(
    hub: &PolicyHub,
    policy: &str,
    version: u64,
    windows: &[u64],
) -> anyhow::Result<Arc<archive::HeldThroughTable>> {
    let key = (policy.to_string(), windows.to_vec());
    if let Some((at, table)) = hub
        .held_through
        .lock()
        .expect("held-through cache")
        .get(&key)
        && *at == version
    {
        return Ok(Arc::clone(table));
    }
    let dir = hub.policy_dir(policy);
    let table = Arc::new(
        archive::held_through_table(&dir, Some(version), windows, &hub.registry)?.unwrap_or(
            archive::HeldThroughTable {
                at_unix: version,
                rows: Vec::new(),
            },
        ),
    );
    let mut cache = hub.held_through.lock().expect("held-through cache");
    if cache.len() >= HELD_THROUGH_CACHE_ENTRIES && !cache.contains_key(&key) {
        cache.clear();
    }
    cache.insert(key, (version, Arc::clone(&table)));
    Ok(table)
}

/// `GET /policy/{p}/held-through?days=4&days=8[&key=<key>…]` — per holder, the balance now and
/// the lowest balance held throughout each window, staking and lock positions folded in exactly
/// as `token-ledger held-through` does (one shared [`archive::held_through_table`]).
///
/// The input a maturity rule reads for a fungible token: settled 2026-11-11 that `$PERP` matures
/// like a Perp, so units moved into a fresh wallet, or staked from one, inside the window are new.
///
/// The reading is taken at the archive's `updated_unix`, not at the clock, so the answer is cached
/// exactly as `/holders` is and goes stale only when the tail writes (every ~300 s on the box).
pub async fn held_through(
    State(hub): State<Arc<PolicyHub>>,
    headers: HeaderMap,
    AxPath(policy): AxPath<String>,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Result<Json<PolicyHeldThroughResponse>, ApiError> {
    gate(&hub, &headers)?;
    let policy = parse_policy(&policy)?;
    let q = parse_held_through_query(&pairs)?;
    let dir = hub.policy_dir(&policy);
    let manifest = archive::load_manifest(&dir).map_err(internal)?;
    let immutable_to = manifest.as_ref().map(archive::immutable_to).unwrap_or(0);
    let updated_unix = manifest.as_ref().map(|m| m.updated_unix).unwrap_or(0);
    let windows: Vec<u64> = q.days.iter().map(|d| d * 86_400).collect();
    // ⚠️ Off the async workers: a miss reads every movement and the observation tier.
    let table = {
        let hub = Arc::clone(&hub);
        let policy = policy.clone();
        tokio::task::spawn_blocking(move || held_through_of(&hub, &policy, updated_unix, &windows))
            .await
            .map_err(|e| internal(anyhow::anyhow!("held-through fold panicked: {e}")))?
            .map_err(internal)?
    };
    Ok(Json(held_through_response(
        policy,
        q.days,
        &table,
        &q.keys,
        immutable_to,
        updated_unix,
    )))
}

/// One sighting of the bonding curve — a point on the launch timeline.
#[derive(Serialize)]
pub struct CurvePointDto {
    pub slot: u64,
    pub unix: u64,
    /// Lovelace the curve held at this sighting.
    pub lovelace: i64,
    /// Tokens still ON the curve — the unsold inventory. ⚠️ Never part of
    /// float: it has never been owned by anyone.
    pub tokens_left: i64,
    /// How far up its own cap, 0.0–1.0. `None` when the datum did not decode,
    /// which is a different statement from 0.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub progress: Option<f64>,
}

/// How we know what state the launch is in. The codebase's basis discipline:
/// an inference and an observation must not read the same.
#[derive(Serialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum LaunchBasis {
    /// The curve reached its cap in an observation we hold.
    CurveAtCap,
    /// Curve sightings stop and other venues' begin — it trades elsewhere now.
    TradedElsewhereAfter,
    /// Curve sightings, none at cap, nothing after.
    StillOnTheCurve,
    /// No curve observation at all.
    NoLaunchObserved,
}

impl LaunchBasis {
    fn state(self) -> &'static str {
        match self {
            LaunchBasis::CurveAtCap | LaunchBasis::TradedElsewhereAfter => "graduated",
            LaunchBasis::StillOnTheCurve => "bonding",
            LaunchBasis::NoLaunchObserved => "unknown",
        }
    }
}

/// `GET /policy/{p}/launch` — a launchpad token's most consequential event,
/// and the shape of it over time.
///
/// Until 2026-09-08 a launch rendered as a transfer to an unnamed script. This
/// is the same data, named.
///
/// Serves the POINTS as well as the summary on purpose: a consumer building
/// its own timeline should not have to accept our reduction of it.
#[derive(Serialize)]
pub struct PolicyLaunchResponse {
    pub policy: String,
    pub cached: bool,
    /// `snek.fun`, or absent when no launchpad observation exists.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub venue: Option<String>,
    pub state: &'static str,
    pub basis: LaunchBasis,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub launched_at_slot: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub launched_at_unix: Option<u64>,
    /// Lovelace at which the pool graduates, INCLUDING the seed, straight
    /// from the datum.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ada_cap_threshold: Option<i64>,
    /// ⚠️ The seed is lovelace the pool was CREATED holding, not money the
    /// curve took. Netting it is the difference between 42,069.01 ADA and a
    /// number that looks right.
    pub curve_seed_lovelace: i64,
    /// What the curve had to collect: `ada_cap_threshold − seed`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ada_to_collect: Option<i64>,
    /// The market cap it graduates at — only when a sighting at the cap lets
    /// us state the tokens left there. Absent rather than estimated.
    ///
    /// ⚠️ This is priced off what the CURVE COLLECTED. The DEX pool that
    /// results opens ~1.88% lower, because a flat ~209.58 ADA executor fee
    /// leaves in the graduation transaction. Rendering one beside the other
    /// without naming both reads as an arithmetic bug rather than a fee.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub graduation_market_cap_lovelace: Option<i64>,
    /// The timeline, ordered by `(slot, curve position)`.
    ///
    /// ⚠️ **Within a slot this is curve position, NOT proven transaction
    /// order.** Sightings sharing a slot are ordered by ascending lovelace,
    /// which is ascending position up the curve — recovering their true
    /// transaction order would mean following the chain of curve UTxOs. A sell
    /// moves back DOWN the curve, so one occurring inside a single block would
    /// appear out of sequence here.
    ///
    /// This matters more than it sounds: MEASURED on $PERP, ten of eleven
    /// sightings share one slot.
    pub points: Vec<CurvePointDto>,
    /// How many distinct slots the points cover. `1` means the whole launch
    /// happened inside a single block, and no ordering within it is proven.
    pub distinct_slots: usize,
    /// Venue observations recorded AFTER the last curve sighting — the
    /// evidence behind `traded-elsewhere-after`.
    pub venues_after: Vec<String>,
}

pub async fn launch(
    State(hub): State<Arc<PolicyHub>>,
    headers: HeaderMap,
    AxPath(policy): AxPath<String>,
) -> Result<Json<PolicyLaunchResponse>, ApiError> {
    gate(&hub, &headers)?;
    let policy = parse_policy(&policy)?;
    let dir = hub.policy_dir(&policy);
    let manifest = archive::load_manifest(&dir).map_err(internal)?;
    let rows = match &manifest {
        Some(m) => crate::archive::read_observations(&dir, m).map_err(internal)?,
        None => Vec::new(),
    };

    // Curve sightings, oldest first. The observer tags them by PRICING MODEL
    // rather than by venue name — `is_curve` covers both the unpriceable
    // (snek.fun) and the priceable (LumpFun v5) sorts — so a third launchpad
    // lands here without this filter learning its name.
    let mut curve: Vec<&policy_archive::Observation> = rows
        .iter()
        .filter(|o| {
            o.decoded
                .as_ref()
                .is_some_and(|d| policy_archive::observation::pricing::is_curve(&d.pricing))
        })
        .collect();
    // ⚠️ SLOT, then CURVE POSITION — and the second key is not a tiebreak for
    // tidiness.
    //
    // MEASURED on $PERP: ten of eleven sightings share ONE slot, because the
    // whole bonding happened inside a single block. Sorting by slot alone
    // leaves those ten in the order the parquet happened to yield, so a
    // consumer drawing a line gets a zigzag through the same instant.
    //
    // Within a slot the true TRANSACTION order is not recoverable here — it
    // would mean following the chain of curve UTxOs, each spending the last.
    // What IS recoverable is the curve's own position: lovelace in and tokens
    // out move strictly together, so ascending lovelace is ascending position
    // up the curve. That is the meaningful axis for a bonding curve and it is
    // deterministic.
    //
    // It is NOT proven time order: a sell moves back down the curve, and one
    // inside a single block would be re-ordered by this. Stated in the
    // response so a consumer can decide whether that matters to it, rather
    // than discovering it from a chart that looks fine.
    curve.sort_by(|a, b| {
        a.slot
            .cmp(&b.slot)
            .then_with(|| a.lovelace.cmp(&b.lovelace))
    });

    let venue = curve
        .first()
        .and_then(|o| o.decoded.as_ref())
        .map(|d| d.venue.clone());
    let last_curve_slot = curve.last().map(|o| o.slot);

    // Anything else, at a venue, after the curve went quiet.
    let mut venues_after: Vec<String> = rows
        .iter()
        .filter(|o| last_curve_slot.is_some_and(|s| o.slot > s))
        .filter_map(|o| o.decoded.as_ref())
        .filter(|d| !policy_archive::observation::pricing::is_curve(&d.pricing))
        .map(|d| d.venue.clone())
        .collect();
    venues_after.sort();
    venues_after.dedup();

    // The datum carries the cap. Take it from the newest sighting that
    // decodes: the parameters do not change, and the newest is likeliest to
    // be the one nearest the cap.
    let pool = curve
        .iter()
        .rev()
        .filter_map(|o| o.datum.as_deref())
        .find_map(mitos_launchpad_decode::decode_bonding_datum);

    let points: Vec<CurvePointDto> = curve
        .iter()
        .map(|o| CurvePointDto {
            slot: o.slot,
            unix: o.block_time,
            lovelace: o.lovelace,
            tokens_left: o.unit_amount,
            progress: pool.as_ref().and_then(|p| p.progress(o.lovelace)),
        })
        .collect();

    // At the cap? Use THAT point's tokens_left; anything else would be an
    // estimate wearing an exact number's clothes.
    let at_cap = points
        .iter()
        .find(|p| p.progress.is_some_and(|f| f >= 0.99));

    // Supply, for the market cap. A full reconcile for one figure, but this
    // route is not polled the way the feed is, and the alternative is asking
    // the caller to join two responses to learn the headline fact about a
    // launch.
    let supply = match at_cap.is_some() {
        false => None,
        true => {
            let jobs = hub.sched.inflight_for(&policy);
            let View { archive, .. } = view(&hub, &policy, &jobs).map_err(internal)?;
            archive.and_then(|mut a| {
                a.reconcile(policy_archive::Diagnose::Totals)
                    .ok()
                    .map(|r| r.balances().iter().map(|b| b.minted).sum::<i64>())
                    .filter(|s| *s > 0)
            })
        }
    };
    let basis = match (curve.is_empty(), at_cap.is_some(), venues_after.is_empty()) {
        (true, _, _) => LaunchBasis::NoLaunchObserved,
        (false, true, _) => LaunchBasis::CurveAtCap,
        (false, false, false) => LaunchBasis::TradedElsewhereAfter,
        (false, false, true) => LaunchBasis::StillOnTheCurve,
    };

    Ok(Json(PolicyLaunchResponse {
        policy,
        cached: manifest.is_some(),
        venue,
        state: basis.state(),
        basis,
        launched_at_slot: curve.first().map(|o| o.slot),
        launched_at_unix: curve.first().map(|o| o.block_time),
        ada_cap_threshold: pool.as_ref().map(|p| p.ada_cap_threshold),
        curve_seed_lovelace: mitos_launchpad_decode::CURVE_SEED_LOVELACE,
        ada_to_collect: pool
            .as_ref()
            .map(|p| p.ada_cap_threshold - mitos_launchpad_decode::CURVE_SEED_LOVELACE),
        graduation_market_cap_lovelace: match (&pool, at_cap, supply) {
            // Needs all three: the cap from the datum, the tokens still on
            // the curve AT the cap, and the token's supply. Absent when any
            // is missing — an estimate here would wear an exact number's
            // clothes.
            (Some(p), Some(c), Some(s)) => p.graduation_market_cap(s, c.tokens_left),
            _ => None,
        },
        distinct_slots: {
            let mut s: Vec<u64> = points.iter().map(|p| p.slot).collect();
            s.dedup();
            s.len()
        },
        points,
        venues_after,
    }))
}

#[derive(Deserialize)]
pub struct StoryQuery {
    /// Window floor, inclusive. Absent = as far back as `limit` reaches.
    pub from: Option<u64>,
    /// Window ceiling, exclusive.
    pub to: Option<u64>,
    pub limit: Option<u32>,
    /// `1` to include 32-byte transaction hashes. **Off by default**: they are
    /// the single largest cost in the payload, and a chart does not need them.
    pub txs: Option<u8>,
    /// `json` for a debugging / non-Rust view. The default is postcard.
    pub format: Option<String>,
}

/// `GET /policy/{p}/story` — **one ordered stream that tells the token's
/// story**, and the surface a visualisation framework is meant to build on.
///
/// The other routes here slice the archive by KIND OF ANALYSIS, which makes us
/// the ones deciding what questions are askable and leaves a consumer joining
/// several time bases before it can draw anything. This slices by TIME and
/// makes the kind a property of each event, so every visualisation is a fold:
/// price is a filter to pool states, holders a fold over transfers, volume a
/// fold over fills, the launch a filter to curve states.
///
/// ⚠️ **Postcard by default, not JSON**, and `policy_archive::story::wire`
/// explains why at length: field names and addresses repeated per event, 64
/// hex characters where 32 bytes would do, and — the silent one — a JS number
/// cannot hold an `i64`. `?format=json` exists for debugging and for consumers
/// that cannot decode postcard; it is not the intended path.
pub async fn story(
    State(hub): State<Arc<PolicyHub>>,
    headers: HeaderMap,
    AxPath(policy): AxPath<String>,
    Query(q): Query<StoryQuery>,
) -> Result<axum::response::Response, ApiError> {
    use axum::response::IntoResponse;
    use policy_archive::story::wire;

    gate(&hub, &headers)?;
    let policy = parse_policy(&policy)?;
    let dir = hub.policy_dir(&policy);
    let manifest = archive::load_manifest(&dir).map_err(internal)?;
    let observations = match &manifest {
        Some(m) => crate::archive::read_observations(&dir, m).map_err(internal)?,
        None => Vec::new(),
    };
    // ⚠️ Built from the observations BEFORE the clip below, and that is not
    // bookkeeping: a LumpFun curve's credential is per-launch, so the only
    // complete set of them is the one the observation tier found. Building the
    // roles from a clipped window would leave fills outside it classified as
    // transfers.
    let roles = crate::archive::venue_roles_for(&observations);

    let jobs = hub.sched.inflight_for(&policy);
    let View { archive, .. } = view(&hub, &policy, &jobs).map_err(internal)?;
    let limit = q.limit.unwrap_or(2_000).clamp(1, 5_000);
    let to = q.to.unwrap_or(u64::MAX);
    let from = q.from.unwrap_or(0);

    let rows = match archive {
        Some(mut a) => a.feed_rows(limit, q.to).map_err(internal)?,
        None => Vec::new(),
    };
    // `feed_rows` pages NEWEST-first from a ceiling; the window's floor is
    // applied here. Stated rather than hidden: a caller asking for a deep
    // window with a small limit gets the newest end of it, not the oldest.
    let rows: Vec<_> = rows.into_iter().filter(|r| r.slot >= from).collect();

    // ⚠️ OBSERVATIONS ARE CLIPPED TO THE SLOTS THE MOVEMENTS ACTUALLY COVER,
    // and this is a correctness fix rather than a size one.
    //
    // `limit` bounds the movements but says nothing about observations, so an
    // earlier version merged EVERY observation in the archive into whatever
    // movement window was asked for. MEASURED in the browser benchmark: a
    // 5,000-movement request came back as 13,265 events over 9,137 slots —
    // 8,265 of them the archive's entire observation history.
    //
    // The size was the least of it. The stream was INCOHERENT: pool states
    // from months earlier sat beside transfers from the last few weeks, so a
    // price series folded from it covered a different period than a holder
    // count folded from the same stream, and nothing in the payload said so.
    let (floor, ceiling) = match (
        rows.iter().map(|r| r.slot).min(),
        rows.iter().map(|r| r.slot).max(),
    ) {
        (Some(lo), Some(hi)) => (lo.max(from), hi.min(to)),
        // No movements in the window: an observation-only stretch is not a
        // window anyone asked for, so it is empty rather than everything.
        _ => (from, from),
    };
    // Markers come from ALL observations, before the clip — that is the point
    // of them. A launch 30 million slots below the window is out of frame, not
    // absent, and only the full set can say so.
    let marks = policy_archive::story::markers(
        &observations,
        manifest.as_ref().and_then(|m| m.first_mint_slot),
        (floor, ceiling),
    );
    let obs: Vec<_> = observations
        .into_iter()
        .filter(|o| o.slot >= floor && o.slot <= ceiling)
        .collect();

    let mut built = policy_archive::story::build(&rows, &obs, &roles).with_markers(marks);
    // A sell on a shared order address (CSwap) names nobody in its own
    // movement; the chain says who placed the order it spent. Without the
    // index, or for a fill in the volatile tip, it stays anonymous and a
    // reader pairs it with its placement itself. See `shared_fills`.
    if let Some(index) = &hub.index {
        let index = index.get();
        let started = std::time::Instant::now();
        let n = crate::shared_fills::name_shared_fills(
            &mut built.events,
            &policy,
            &roles,
            &mut crate::shared_fills::IndexChain::new(&index),
            crate::shared_fills::MAX_FILLS,
        );
        if n.named + n.unnamed > 0 {
            tracing::info!(
                policy,
                named = n.named,
                unnamed = n.unnamed,
                ms = started.elapsed().as_millis() as u64,
                "story: shared-order fills named from the chain"
            );
        }
    }
    let lo = built.events.first().map(|e| e.slot).unwrap_or(from);
    let hi = built.events.last().map(|e| e.slot).unwrap_or(from);
    let complete = manifest
        .as_ref()
        .is_some_and(|m| m.completeness() == policy_archive::Completeness::Complete);
    let stream = wire::encode(
        &built,
        &policy,
        lo,
        hi,
        complete,
        match q.txs.unwrap_or(0) {
            0 => wire::Txs::Omit,
            _ => wire::Txs::Include,
        },
    );

    match q.format.as_deref() {
        Some("json") => Ok(Json(stream).into_response()),
        _ => {
            let bytes = wire::to_bytes(&stream).map_err(|e| internal(anyhow::anyhow!("{e}")))?;
            Ok((
                [(axum::http::header::CONTENT_TYPE, "application/octet-stream")],
                bytes,
            )
                .into_response())
        }
    }
}

/// `GET /policy/{policy}/tx/{hash}` — ONE row by hash. Never scans.
pub async fn row_at(
    State(hub): State<Arc<PolicyHub>>,
    headers: HeaderMap,
    AxPath((policy, hash)): AxPath<(String, String)>,
) -> Result<Json<PolicyRowAtResponse>, ApiError> {
    gate(&hub, &headers)?;
    let policy = parse_policy(&policy)?;
    let raw = hex::decode(&hash)
        .ok()
        .filter(|b| b.len() == 32)
        .ok_or_else(|| {
            ApiError(
                StatusCode::BAD_REQUEST,
                "expected a 32-byte transaction hash in hex".into(),
            )
        })?;
    let jobs = hub.sched.inflight_for(&policy);
    let View {
        mut archive, lives, ..
    } = view(&hub, &policy, &jobs).map_err(internal)?;
    let mut rows = match archive.as_mut() {
        Some(a) => a.movements_of(&raw).map_err(internal)?,
        None => Vec::new(),
    };
    for l in &lives {
        rows.extend(l.buffer.iter().filter(|m| m.tx_hash == raw).cloned());
    }
    let cached = archive.is_some() || !lives.is_empty();
    Ok(Json(PolicyRowAtResponse {
        policy,
        cached,
        row: crate::archive::fold_rows(rows).pop().map(to_dto),
    }))
}

/// `POST /policy/{policy}/refresh?to_slot=S` — walk this policy to its
/// mint.
///
/// `to_slot` is the first mint as the caller learned it (the query keeps
/// its old name). One walk per policy, whoever asked: joining a walk
/// already wanted is a no-op. Tiers gate what a reader sees, never how far
/// this goes. With the pool, the walk's first job — the newest ten days —
/// starts within one job of whatever is running.
pub async fn refresh(
    State(hub): State<Arc<PolicyHub>>,
    headers: HeaderMap,
    AxPath(policy): AxPath<String>,
    Query(q): Query<RefreshQuery>,
) -> Result<Json<PolicyJob>, ApiError> {
    gate(&hub, &headers)?;
    let policy = parse_policy(&policy)?;
    if let Some(state) = hub.get(&policy)
        && !state.is_terminal()
        && hub.walking(&policy)
    {
        return Ok(Json(state));
    }
    let first_mint = q.to_slot.or_else(|| hub.first_mint_from_index(&policy));
    // ⚠️ NO FLOOR IS REFUSED, not defaulted to genesis.
    //
    // A walk asked for without a floor reads every chunk back to slot 0. MEASURED
    // on $BUNNY, whose first mint sits at slot 201,229,506 of 201.3M: 235 passes,
    // 229.5 s of walk-worker time, **234 of them empty**, ~9,320 chunk files read
    // to find 53 rows. The index was 3 hours behind that mint — the snapshot
    // cannot cover a policy minted since the last immutable chunk, which is
    // exactly the policy somebody wants to ingest.
    //
    // So say which source of truth is missing instead of paying for the guess.
    // `?to_slot=0` still reads from genesis when that is what the caller means.
    let Some(first_mint) = first_mint else {
        return Err(ApiError(
            StatusCode::CONFLICT,
            format!(
                "no floor for {policy}: the policy index has not reached it (it covers \
                 complete chunks only), and no ?to_slot= was given. Pass the first mint slot, \
                 or ?to_slot=0 to read from genesis deliberately."
            ),
        ));
    };
    hub.set(&policy, PolicyJob::Queued);
    hub.sched.want_walk(&policy, Some(first_mint));
    Ok(Json(PolicyJob::Queued))
}

/// `POST /policy/{policy}/seek?at=S` — read the window ending at `S`.
///
/// The reader asked for a stretch nothing has read; its job goes to the
/// seek workers, never behind a walk, and its inputs resolve through the
/// tx-index on the spot. Declined when the stretch is read, when a job
/// over it is already queued or running, or when it lies below the mint.
pub async fn seek(
    State(hub): State<Arc<PolicyHub>>,
    headers: HeaderMap,
    AxPath(policy): AxPath<String>,
    Query(q): Query<SeekQuery>,
) -> Result<Json<crate::scheduler::SeekResponse>, ApiError> {
    gate(&hub, &headers)?;
    let policy = parse_policy(&policy)?;
    Ok(Json(hub.sched.seek(&hub, &policy, q.at)))
}

/// `GET /policy/{policy}/events` — job progress until terminal.
#[derive(Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
enum Idle {
    Idle,
}

pub async fn events(
    State(hub): State<Arc<PolicyHub>>,
    headers: HeaderMap,
    AxPath(policy): AxPath<String>,
) -> Result<Sse<ReceiverStream<Result<Event, Infallible>>>, ApiError> {
    gate(&hub, &headers)?;
    let policy = parse_policy(&policy)?;
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Event, Infallible>>(8);
    tokio::spawn(async move {
        loop {
            let (event, done) = match hub.get(&policy) {
                Some(s) => {
                    let done = s.is_terminal();
                    (Event::default().json_data(&s), done)
                }
                None => (Event::default().json_data(&Idle::Idle), true),
            };
            let Ok(event) = event else { break };
            if tx.send(Ok(event)).await.is_err() {
                break;
            }
            if done {
                break;
            }
            tokio::time::sleep(Duration::from_millis(700)).await;
        }
    });
    Ok(Sse::new(ReceiverStream::new(rx)).keep_alive(KeepAlive::default()))
}

fn internal(e: anyhow::Error) -> ApiError {
    ApiError(StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}"))
}

/// The policy routes, for mounting beside the artifact path.
pub fn router(hub: Arc<PolicyHub>) -> Router {
    Router::new()
        .route("/policy/{policy}", get(feed))
        .route("/policy/{policy}/tx/{hash}", get(row_at))
        .route("/policy/{policy}/density", get(density))
        // The interpretive tiers — what the movements MEAN. Present in the
        // archive since 2026-09-08 and unreachable over HTTP until now.
        .route("/policy/{policy}/price", get(price))
        // The pools behind the price, one row each: which pools EXIST, for a
        // caller that has to spend one rather than read their sum.
        .route("/policy/{policy}/pools", get(pools))
        .route("/policy/{policy}/unrecognised", get(unrecognised))
        .route("/policy/{policy}/live", get(live))
        .route("/policy/{policy}/holders", get(holders))
        .route("/policy/{policy}/held-through", get(held_through))
        .route("/policy/{policy}/trades", get(trades))
        .route("/policy/{policy}/supply", get(supply))
        .route("/policy/{policy}/launch", get(launch))
        // THE stream. The routes above are summaries derived from the same
        // archive; this is the substrate a consumer folds for itself.
        .route("/policy/{policy}/story", get(story))
        .route("/policy/{policy}/refresh", post(refresh))
        .route("/policy/{policy}/seek", post(seek))
        .route("/policy/{policy}/events", get(events))
        // Every route above is a demand signal for the tip's warm pass — see
        // [`PolicyHub::touch`]. `route_layer`, so only a MATCHED policy route
        // is recorded and a 404 costs nothing.
        .route_layer(middleware::from_fn_with_state(hub.clone(), touch_read))
        .with_state(hub)
}

/// Note which policy a request is about, for the tip's demand-based warm.
///
/// ⚠️ Ahead of the handler and ahead of `gate`, deliberately: whether an
/// unauthenticated probe counts as demand is a judgement, and the answer here
/// is yes — a 401 still means something asked for that policy.
async fn touch_read(
    State(hub): State<Arc<PolicyHub>>,
    req: axum::extract::Request,
    next: Next,
) -> axum::response::Response {
    if let Some(policy) = policy_in_path(req.uri().path()) {
        hub.touch(&policy);
    }
    next.run(req).await
}

/// `/policy/<56 hex>/...` → `<56 hex>`, validated.
///
/// ⚠️ Validated rather than trimmed: the map this feeds is bounded by count,
/// not by length, and a caller-supplied string is exactly what not to key a
/// cache on without looking at it.
fn policy_in_path(path: &str) -> Option<String> {
    let policy = path.strip_prefix("/policy/")?.split('/').next()?;
    let ok = policy.len() == 56 && policy.bytes().all(|b| b.is_ascii_hexdigit());
    ok.then(|| policy.to_ascii_lowercase())
}

#[cfg(test)]
mod pools_tests {
    use super::*;
    use policy_archive::observation::{Decoded, Observation, pricing};
    use policy_archive::view::PolicyView;

    const DAY: u64 = 86_400;

    /// One pool sighting. `quote` is lovelace when `ada`, else a token.
    fn seen(
        slot: u64,
        addr: &str,
        nft: &[u8],
        base: i64,
        quote: Option<i64>,
        ada: bool,
    ) -> Observation {
        Observation {
            slot,
            block_time: 1_700_000_000 + slot,
            tx_hash: vec![(slot % 251) as u8; 32],
            address: addr.into(),
            lovelace: 2_000_000,
            unit_name: b"PERP COIN".to_vec(),
            unit_amount: base,
            datum: None,
            decoded: Some(Decoded {
                venue: "splash".into(),
                key_policy: vec![0xab; 28],
                key_name: nft.to_vec(),
                key_basis: "datum".into(),
                base_reserve: base,
                quote_policy: Some(if ada { Vec::new() } else { vec![7; 28] }),
                quote_name: Some(if ada { Vec::new() } else { b"USD".to_vec() }),
                quote_reserve: quote,
                fee_bps: None,
                total_lp: None,
                reserve_source: "value".into(),
                pricing: pricing::CONSTANT_PRODUCT.into(),
            }),
            output_index: Some(0),
            spent: false,
        }
    }

    fn table(rows: &[Observation]) -> PolicyPoolsResponse {
        let at = rows.iter().map(|o| o.slot).max().unwrap_or(0);
        pools_of("p".into(), true, &PolicyView::from_observations(rows), at)
    }

    /// A policy whose only pool went quiet: judged at its own last sighting
    /// the pool looks current forever. Judged at what the archive has READ —
    /// forty days past it, every block of them seen and empty — it is stale.
    #[test]
    fn a_quiet_pool_is_judged_at_the_coverage_not_its_own_sighting() {
        let seen_at = 100 * DAY;
        let rows = vec![seen(
            seen_at,
            "addr1pool",
            b"quiet",
            1_000,
            Some(5_000_000_000),
            true,
        )];
        assert_eq!(
            judged_at(None, &rows),
            seen_at,
            "nothing read: the sighting"
        );
        let read_to = seen_at + 40 * DAY;
        let at = judged_at(Some(read_to), &rows);
        assert_eq!(at, read_to);
        let t = pools_of("p".into(), true, &PolicyView::from_observations(&rows), at);
        assert_eq!(t.pools[0].bucket, "stale");
        assert_eq!(
            judged_at(Some(seen_at - DAY), &rows),
            seen_at,
            "a sighting above the coverage still counts"
        );
    }

    /// Every combination of archive, wanted walk and last job lands on the
    /// status a caller would act on.
    #[test]
    fn the_walk_status_names_what_a_caller_should_do() {
        let running = PolicyJob::Running {
            fraction: 0.5,
            floor: 1,
            date: "2026-10-23".into(),
            chunks_done: 1,
            chunks_total: 2,
            written: 3,
            updated: Vec::new(),
            unresolved: 0,
        };
        let failed = PolicyJob::Failed {
            error: "koios".into(),
        };
        let done = PolicyJob::Done {
            written: 1,
            backfilled: 0,
            unresolved: 0,
            secs: 1.0,
        };
        use WalkStatus::*;
        let cases = [
            ((false, false, None), Unwalked),
            ((false, true, None), Queued),
            ((false, true, Some(&PolicyJob::Queued)), Queued),
            ((false, true, Some(&running)), Walking),
            ((false, false, Some(&failed)), Failed),
            // A retry wanted after a failure is queued again, not failed.
            ((false, true, Some(&failed)), Queued),
            ((true, false, None), Walked),
            ((true, false, Some(&failed)), Walked),
            ((true, false, Some(&done)), Walked),
            ((true, true, Some(&running)), Refreshing),
        ];
        for ((cached, wanted, job), want) in cases {
            assert_eq!(
                walk_status(cached, wanted, job),
                want,
                "cached {cached}, wanted {wanted}, job {job:?}"
            );
        }
    }

    /// A mainnet address: script payment credential `script`, staked to
    /// `stake` — how an order script appears once per user.
    fn script_at(script: [u8; 28], stake: u8) -> String {
        use pallas_addresses::{
            Network, ShelleyAddress, ShelleyDelegationPart, ShelleyPaymentPart,
        };
        ShelleyAddress::new(
            Network::Mainnet,
            ShelleyPaymentPart::Script(script.into()),
            ShelleyDelegationPart::Key([stake; 28].into()),
        )
        .to_bech32()
        .expect("bech32")
    }

    fn unread(slot: u64, addr: &str) -> Observation {
        Observation {
            decoded: None,
            ..seen(slot, addr, b"x", 1, None, true)
        }
    }

    /// Unrecognised outputs are named by SCRIPT and classified against the
    /// venue registry, in priority order: a registered pool nothing decoded,
    /// then unknown scripts, then order escrows — busiest first within each.
    ///
    /// One order script under three users' stake keys is ONE entry: the
    /// $ALIENS table had Splash's order script in eight of its ten slots when
    /// this grouped by address. And it sorts LAST however busy it is, because
    /// an order waiting for its batcher is expected, not a gap.
    #[test]
    fn unrecognised_outputs_are_grouped_by_script_and_classified() {
        use mitos_dex_decode::{cswap, splash};
        let order = splash::ORDER_CRED;
        let (alice, bob, carol) = (
            script_at(order, 0xa1),
            script_at(order, 0xb2),
            script_at(order, 0xc3),
        );
        let unknown = script_at([2; 28], 0xa1);
        let rows = vec![
            unread(10, &alice),
            unread(30, &bob),
            unread(20, &carol),
            unread(25, &alice),
            unread(12, &unknown),
            unread(15, "not-a-shelley-address"),
            unread(5, cswap::POOL_SCRIPT_ADDR),
            seen(40, "addr1pool", b"deep", 900, Some(26_000_000_000), true),
        ];
        assert_eq!(
            unrecognised_scripts(&rows, &mitos_registry::Registry::pinned()),
            vec![
                UnrecognisedScriptDto {
                    kind: UnrecognisedKind::UndecodedPool,
                    venue: Some("cswap".to_string()),
                    credential: mitos_cohort::payment_cred(cswap::POOL_SCRIPT_ADDR)
                        .map(hex::encode),
                    address: cswap::POOL_SCRIPT_ADDR.into(),
                    addresses: 1,
                    outputs: 1,
                    last_seen_slot: 5,
                },
                UnrecognisedScriptDto {
                    kind: UnrecognisedKind::UnknownScript,
                    venue: None,
                    credential: None,
                    address: "not-a-shelley-address".into(),
                    addresses: 1,
                    outputs: 1,
                    last_seen_slot: 15,
                },
                UnrecognisedScriptDto {
                    kind: UnrecognisedKind::UnknownScript,
                    venue: None,
                    credential: Some(hex::encode([2u8; 28])),
                    address: unknown.clone(),
                    addresses: 1,
                    outputs: 1,
                    last_seen_slot: 12,
                },
                UnrecognisedScriptDto {
                    kind: UnrecognisedKind::Order,
                    venue: Some("splash".to_string()),
                    credential: Some(hex::encode(order)),
                    address: bob.clone(),
                    addresses: 3,
                    outputs: 4,
                    last_seen_slot: 30,
                },
            ]
        );
    }

    /// The $ALIENS scripts that read as unknown against the DEX registry
    /// alone, each by its REAL address: snek.fun's order contract, the
    /// CrowdLock (cnft.tools) and snek.fun lock platforms, and the registered
    /// burn sink. All four are known to this workspace; none is a gap.
    #[test]
    fn launchpad_orders_locks_and_burns_are_known_not_unknown() {
        let cases = [
            (
                // snek.fun's order contract, one of its per-user addresses.
                "addr1z8v3gwkxx3emz73pt5dhfpxlk6kxkjsqqkltpcn2djsze9s6xsg7kr5gjfvugzp3vjwhdnnm270eqgely8fq5v4k5eksgs9scy",
                UnrecognisedKind::Order,
                Some("snek.fun"),
            ),
            (
                // CrowdLock, one locker's address.
                "addr1zyupekdkyr8f6lrnm4zulcs8juwv080hjfgsqvgkp98kkdhym9auk0rgpz3lurkryvhl55046ak6ex4tlyj6mxxj735syr937w",
                UnrecognisedKind::Lock,
                Some("crowdlock"),
            ),
            (
                "addr1w8wma0rzvdexhnqrty6t8dcur7c5ffu2rjau2ayec3d3azg5qp35x",
                UnrecognisedKind::Lock,
                Some("snek.fun"),
            ),
            (
                "addr1w8qmxkacjdffxah0l3qg8hq2pmvs58q8lcy42zy9kda2ylc6dy5r4",
                UnrecognisedKind::Burn,
                None,
            ),
            (
                // A token-drop vault on $NikePig, registered as an airdropper
                // with no operator named.
                "addr1wysrmj9a67x6gntfrw2f7ky4zh4wd6sd0d4jftws4gpp86gw3kf46",
                UnrecognisedKind::Airdrop,
                None,
            ),
            (
                // Shaped like the sink, registered nowhere: still unknown.
                "addr1w8n8kq3j96v03a3znqqy9f54prt8uf6s4lyj7nuf2cvg2ucnwhs68",
                UnrecognisedKind::UnknownScript,
                None,
            ),
        ];
        for (address, kind, by) in cases {
            let cred = mitos_cohort::payment_cred(address);
            assert_eq!(
                UnrecognisedKind::of(address, cred.as_ref(), &mitos_registry::Registry::pinned()),
                (kind, by.map(str::to_string)),
                "{address}"
            );
        }
    }

    /// `/pools` carries the totals by kind over EVERY script and only the
    /// first [`UNRECOGNISED_TOP`]; the totals add up to the whole.
    #[test]
    fn the_summary_totals_every_script_and_names_the_first_ten() {
        let mut rows: Vec<Observation> = (0..15u8)
            .map(|i| unread(u64::from(i), &script_at([i + 10; 28], 0xa1)))
            .collect();
        let order = mitos_dex_decode::splash::ORDER_CRED;
        rows.push(unread(99, &script_at(order, 0xa1)));
        rows.push(unread(98, &script_at(order, 0xb2)));
        let summary = unrecognised_summary(unrecognised_scripts(
            &rows,
            &mitos_registry::Registry::pinned(),
        ));
        assert_eq!(summary.outputs, 17);
        assert_eq!(
            summary.by_kind,
            UnrecognisedKinds {
                undecoded_pool: 0,
                unknown_script: 15,
                order: 2,
                lock: 0,
                burn: 0,
                airdrop: 0,
            }
        );
        assert_eq!(summary.top.len(), UNRECOGNISED_TOP);
        assert!(
            summary
                .top
                .iter()
                .all(|s| s.kind == UnrecognisedKind::UnknownScript),
            "fifteen unknown scripts outrank the order however busy it is"
        );
    }

    /// Each pool once, at its newest sighting, deepest priceable pool first,
    /// and a pool untouched past the horizon judged stale rather than summed.
    #[test]
    fn pools_are_listed_once_deepest_first_with_stale_last() {
        let now = 100 * DAY;
        let rows = vec![
            // The same pool seen twice: only the newer state is listed.
            seen(
                now - 10,
                "addr1pool",
                b"deep",
                1_000,
                Some(10_000_000_000),
                true,
            ),
            seen(now, "addr1pool", b"deep", 900, Some(26_000_000_000), true),
            seen(
                now - 5,
                "addr1pool",
                b"shallow",
                50,
                Some(500_000_000),
                true,
            ),
            // Withdrawn long ago: its last state is real but no longer counts.
            seen(
                now - 60 * DAY,
                "addr1pool",
                b"gone",
                5_000,
                Some(90_000_000_000),
                true,
            ),
            // Paired with a token, so it cannot be quoted in ADA on its own.
            seen(now - 1, "addr1other", b"tok", 70, Some(9_000), false),
        ];
        let t = table(&rows);
        let got: Vec<(String, &str)> = t
            .pools
            .iter()
            .map(|p| (p.key_name.clone(), p.bucket))
            .collect();
        let want: Vec<(String, &str)> = [
            ("deep", "priced"),
            ("shallow", "priced"),
            ("tok", "priced"),
            ("gone", "stale"),
        ]
        .into_iter()
        .map(|(name, bucket)| (hex::encode(name), bucket))
        .collect();
        assert_eq!(got, want);
        let deep = &t.pools[0];
        assert_eq!(
            deep.quote.as_deref(),
            Some("26000000000"),
            "the newest state"
        );
        assert!(deep.ada_paired && deep.above_floor);
        assert_eq!(deep.quote_policy.as_deref(), Some(""), "empty means ADA");
        assert!(!t.pools[2].ada_paired && !t.pools[2].above_floor);
    }

    /// An archive with nothing in it says so, rather than erroring.
    #[test]
    fn no_rows_is_an_empty_table() {
        let t = table(&[]);
        assert!(t.pools.is_empty());
        assert_eq!(t.unrecognised.outputs, 0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn party(addr: &str, amount: i64) -> archive::PartyMove {
        archive::PartyMove {
            address: addr.into(),
            amount,
        }
    }

    fn unit(net_mint: i64, parties: Vec<archive::PartyMove>) -> archive::UnitMove {
        archive::UnitMove {
            name: b"SpaceBud904".to_vec(),
            net_mint,
            parties,
        }
    }

    /// The ordinary case: one loser, one gainer, nothing minted.
    #[test]
    fn one_each_side_is_a_transfer() {
        let d = direction(&unit(0, vec![party("alice", -1), party("bob", 1)]));
        assert!(
            matches!(d, DirectionDto::Transfer { ref from, ref to } if from == "alice" && to == "bob"),
        );
    }

    #[test]
    fn a_mint_names_only_its_recipient() {
        let d = direction(&unit(1, vec![party("bob", 1)]));
        assert!(matches!(d, DirectionDto::Mint { ref to } if to == "bob"));
    }

    #[test]
    fn a_burn_names_only_its_source() {
        let d = direction(&unit(-1, vec![party("alice", -1)]));
        assert!(matches!(d, DirectionDto::Burn { ref from } if from == "alice"));
    }

    /// THE CASE THE STORE REFUSES TO GUESS.
    ///
    /// A batched fill has several parties on a side. "Largest delta is the
    /// sender" is wrong exactly here, so the answer is that there isn't one —
    /// and the parties travel alongside so a consumer can do better if it
    /// knows more than we do.
    #[test]
    fn several_parties_on_a_side_is_ambiguous_not_a_guess() {
        let d = direction(&unit(
            0,
            vec![party("a", -1), party("b", -1), party("c", 2)],
        ));
        assert!(
            matches!(d, DirectionDto::Ambiguous),
            "{:?}",
            "not ambiguous"
        );
    }

    /// A gainer with no loser and no mint is the progressive walk's signature:
    /// the source output sits below the floor. Distinct from ambiguity because
    /// walking deeper RESOLVES it, and a UI should say so rather than shrug.
    #[test]
    fn an_arrival_with_no_source_reads_as_below_the_floor() {
        let d = direction(&unit(0, vec![party("bob", 1)]));
        assert!(matches!(d, DirectionDto::SourceBelowFloor { ref to } if to == "bob"));
    }

    /// THE THREE SPELLINGS ARE ONE VOCABULARY.
    ///
    /// `store::Completeness::as_wire` (the forward walk's sqlite ledger),
    /// `policy_archive::Completeness::as_wire` (the archive's footer and
    /// manifest — what this API now serves) and `shared_types::policy_feed::
    /// Completeness`'s serde representation cross the tunnel as the same
    /// strings. A drift is silent in the worst way: an unknown variant
    /// deserialises to the `Unrecorded` default, so every ledger would quietly
    /// read as "coverage unknown" and no error would ever be raised.
    ///
    /// Pinned here rather than in the consumer because this is the side that
    /// writes them.
    #[test]
    fn the_wire_spellings_are_exhaustive_and_stable() {
        use crate::store::Completeness;
        let spellings: Vec<&str> = Completeness::ALL.iter().map(|c| c.as_wire()).collect();
        assert_eq!(spellings, vec!["complete", "partial", "unrecorded"]);
        // Distinct, or two states would collapse into one on the wire.
        let mut sorted = spellings.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted.len(), Completeness::ALL.len());
        let archive: Vec<&str> = policy_archive::Completeness::ALL
            .iter()
            .map(|c| c.as_wire())
            .collect();
        assert_eq!(archive, spellings, "the archive speaks the ledger's words");
    }

    /// The stored form round-trips, and an ABSENT row is `Unrecorded` — the
    /// distinction the `Option<bool>` this replaced could not express.
    #[test]
    fn completeness_round_trips_through_its_stored_code() {
        use crate::store::Completeness;
        for state in Completeness::ALL {
            assert_eq!(Completeness::from_code(state.code()), state, "{state:?}");
        }
        assert_eq!(Completeness::from_code(None), Completeness::Unrecorded);
    }

    /// The asymmetry is load-bearing: a partial ledger must not label its
    /// movements as holdings, but an unrecorded one keeps its supply reports
    /// rather than breaking every pre-flag token.
    #[test]
    fn only_a_complete_ledger_reports_holdings_but_only_partial_loses_supply_reports() {
        use crate::store::Completeness;
        assert!(Completeness::Complete.balances_are_holdings());
        assert!(!Completeness::Partial.balances_are_holdings());
        assert!(
            !Completeness::Unrecorded.balances_are_holdings(),
            "unknown must not be presented as holdings"
        );

        assert!(Completeness::Complete.supply_reports_defined());
        assert!(!Completeness::Partial.supply_reports_defined());
        assert!(
            Completeness::Unrecorded.supply_reports_defined(),
            "pre-flag ledgers keep working"
        );
    }

    fn live_row(slot: u64, tx: u8, unit: &str, addr: &str, amount: i64, net_mint: i64) -> Movement {
        Movement {
            slot,
            block_time: 1_700_000_000 + slot,
            tx_hash: vec![tx; 32],
            unit_name: unit.as_bytes().to_vec(),
            address: addr.to_string(),
            amount,
            net_mint,
            tx_index: tx as u32,
        }
    }

    /// The live buffer: its histogram counts transactions once however many
    /// rows they have, a correction to an ARCHIVED transaction (above the
    /// ceiling) adds a movement but never a transaction, a page takes the
    /// newest transactions with every row of theirs, and a flush replaces
    /// the buffer with the segments that now hold it.
    #[test]
    fn the_live_tier_counts_and_pages_like_the_archive() {
        let mut live = Live::new(3);
        live.ceiling = 1_000;
        let dir = std::path::Path::new("/tmp/pass");
        live.publish(
            dir,
            &[
                live_row(900, 1, "A", "alice", 1, 1),
                live_row(900, 1, "B", "alice", 1, 1),
                live_row(800, 2, "A", "bob", 1, 0),
                live_row(800, 2, "A", "carol", -1, 0),
                // A correction for a transaction an earlier pass published.
                live_row(1_500, 9, "A", "dave", -1, 0),
            ],
            &[],
        );
        assert_eq!(live.buffered_txs(), 2);
        assert_eq!(live.buffered_slots(), (Some(800), Some(1_500)));
        let d = live.buffered_density(86_400);
        assert_eq!(d.iter().map(|b| b.txs).sum::<u64>(), 2);
        assert_eq!(d.iter().map(|b| b.mints).sum::<u64>(), 1);
        assert_eq!(d.iter().map(|b| b.movements).sum::<u64>(), 5);

        let none: HashSet<Vec<u8>> = HashSet::new();
        let page = live.page(1, u64::MAX, &none);
        assert!(page.iter().all(|m| m.tx_hash == vec![1; 32]), "{page:?}");
        assert_eq!(page.len(), 2);
        let older = live.page(1, 900, &none);
        assert!(older.iter().all(|m| m.tx_hash == vec![2; 32]));
        // The correction rides along only with the archived transaction it
        // corrects.
        let archived: HashSet<Vec<u8>> = [vec![9; 32]].into_iter().collect();
        let with = live.page(1, u64::MAX, &archived);
        assert_eq!(with.len(), 3);
        assert!(with.iter().any(|m| m.tx_hash == vec![9; 32]));
        assert_eq!(older.len(), 2, "both rows of the transaction come along");

        // A flush: the segments take over, the buffer empties.
        live.publish(
            dir,
            &[live_row(700, 3, "A", "erin", 1, 0)],
            &[archive::FileEntry {
                file: "seg-0000.parquet".into(),
                rows: 6,
                min_slot: Some(700),
                max_slot: Some(1_500),
                units: 0,
            }],
        );
        assert!(live.buffer.is_empty());
        assert_eq!(live.segments.len(), 1);
        assert_eq!(live.segments[0].1, archive::FileKind::Movements);
        assert_eq!(live.buffered_txs(), 0);
    }

    /// Zero-amount parties are filtered at write time, but a row assembled from
    /// an older ledger could carry one; it must not turn a clean transfer into
    /// an ambiguous mess.
    #[test]
    fn a_transfer_survives_a_stray_zero_party() {
        let d = direction(&unit(
            0,
            vec![party("alice", -1), party("bob", 1), party("idle", 0)],
        ));
        assert!(matches!(d, DirectionDto::Transfer { .. }));
    }

    fn pairs(raw: &[(&str, &str)]) -> Vec<(String, String)> {
        raw.iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn query(raw: &[(&str, &str)]) -> Option<HeldThroughQuery> {
        parse_held_through_query(&pairs(raw)).ok()
    }

    /// `days` defaults to the Perps schedule, takes repeats and commas in the order asked, and
    /// refuses what would silently answer a different question.
    #[test]
    fn held_through_query_parses_windows_and_keys() {
        let default = query(&[]).expect("empty query");
        assert_eq!(default.days, vec![4, 8]);
        assert!(default.keys.is_empty());
        assert_eq!(
            query(&[("days", "8"), ("days", "4")])
                .expect("repeats")
                .days,
            vec![8, 4]
        );
        let q = query(&[("days", "4,8"), ("key", "aa, bb"), ("key", "cc")]).expect("commas");
        assert_eq!(q.days, vec![4, 8]);
        assert_eq!(
            q.keys,
            ["aa", "bb", "cc"].into_iter().map(String::from).collect()
        );
        for refused in [
            &[("days", "0")][..],
            &[("days", "four")],
            &[("days", "366")],
            &[("days", "1,2,3,4,5")],
            &[("day", "4")],
        ] {
            assert!(query(refused).is_none(), "{refused:?}");
        }
    }

    /// The wire shape premint-status reads: amounts as strings, `held` aligned with `days`,
    /// `parties` counted before the key filter.
    #[test]
    fn held_through_response_shape() {
        let table = archive::HeldThroughTable {
            at_unix: 1_794_000_000,
            rows: vec![
                archive::HeldThroughRow {
                    key: "aa".into(),
                    now: 9_007_199_254_740_993,
                    held: vec![5, 3],
                    positioned: 2,
                },
                archive::HeldThroughRow {
                    key: "bb".into(),
                    now: 10,
                    held: vec![10, 10],
                    positioned: 0,
                },
            ],
        };
        let keys: HashSet<String> = ["bb".to_string()].into_iter().collect();
        let all = held_through_response(
            "p".into(),
            vec![4, 8],
            &table,
            &HashSet::new(),
            7,
            1_794_000_000,
        );
        assert_eq!(all.holders.len(), 2);
        let body = serde_json::to_value(&all).expect("serialises");
        assert_eq!(body["days"][1], 8);
        assert_eq!(body["at_unix"], 1_794_000_000u64);
        assert_eq!(body["parties"], 2);
        assert_eq!(body["immutable_to"], 7);
        assert_eq!(body["holders"][0]["key"], "aa");
        // Above 2^53: a JSON number would round it.
        assert_eq!(body["holders"][0]["now"], "9007199254740993");
        assert_eq!(body["holders"][0]["held"][0], "5");
        assert_eq!(body["holders"][0]["held"][1], "3");
        assert_eq!(body["holders"][0]["positioned"], "2");

        let one = held_through_response("p".into(), vec![4, 8], &table, &keys, 7, 1_794_000_000);
        assert_eq!(one.parties, 2, "counted before the filter");
        assert_eq!(
            one.holders,
            vec![HeldThroughDto {
                key: "bb".into(),
                now: "10".into(),
                held: vec!["10".into(), "10".into()],
                positioned: "0".into(),
            }]
        );
    }
}
