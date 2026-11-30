//! The `sieve-activity` lane — batched, count-only qualifying-transaction jobs.
//!
//! A THIRD lane beside `sieve-shallow` and `sieve-deep` (see `jobs.rs`), and
//! deliberately not one of them: those serve flow-explorer, and a batch of
//! fifty stakes asked for by somebody else's reward programme must never put
//! a reader's 30-day scan behind it. Separate thread, separate channel,
//! separate registry.
//!
//! It coalesces the same way the others do — wait [`super::jobs::GATHER`],
//! drain everything queued, ONE sweep across every stake in it — because a
//! sweep's cost is chain-size-bound, not wallet-count-bound. The one addition
//! is a cap: at most [`Config::sweep_stakes`] distinct stakes per sweep, so a
//! backlog splits into several sweeps rather than one whose hit-decoding and
//! memory grow without bound. Jobs leave the queue whole and in order; a job
//! that would overflow the cap waits for the next sweep.
//!
//! COUNT-ONLY, and that is what keeps it cheap and harmless:
//! - no sender resolution (the ~150 s tx-index pass the deep lane pays);
//! - nothing written to the flows cache — a 180-day window classified without
//!   the wallet's earlier UTxOs is provisional by construction, and storing
//!   it would hand flow-explorer partial history posing as a whole one;
//! - the scan reads only `[now − window_days, tip]`;
//! - only transactions the wallet SIGNED are counted, from the witness set of
//!   txs the sieve already matched (see [`crate::qualify`]).
//!
//! The decision itself lives in [`crate::qualify`].

use std::collections::hash_map::RandomState;
use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::{BuildHasher, Hasher};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use pallas_addresses::{Address, Network, StakePayload};
use serde::{Deserialize, Serialize};

use crate::excavate::{self, SHELLEY_START_SLOT};
use crate::progress::Progress;
use crate::qualify::{self, ByKind, Wallet};
use crate::serve::jobs::{GATHER, now_slot};
use crate::target;

/// Stakes one request may ask about.
pub const MAX_STAKES_PER_REQUEST: usize = 50;
/// Window when the request names none.
pub const DEFAULT_WINDOW_DAYS: u64 = 180;
/// How long a finished job stays readable.
const KEEP_FINISHED: Duration = Duration::from_secs(3600);

#[derive(Clone)]
pub struct Config {
    pub immutable: PathBuf,
    pub tail_db: PathBuf,
    /// market-ledger sqlite. Unlike flow enrichment this is NOT optional: a
    /// count that silently skipped marketplace events would under-report
    /// every NFT trader, so an unreadable ledger fails the job.
    pub market_db: PathBuf,
    pub threads: usize,
    /// Longest window a request may ask for.
    pub max_window_days: u64,
    /// Distinct stakes per sweep. Never below one request's worth.
    pub sweep_stakes: usize,
}

/// `POST /qualifying` body.
#[derive(Debug, Deserialize)]
pub struct Request {
    pub stakes: Vec<String>,
    #[serde(default)]
    pub window_days: Option<u64>,
}

/// A request that passed validation: canonical stakes, a concrete window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Validated {
    pub stakes: Vec<String>,
    pub window_days: u64,
}

/// Why a request was refused — rendered as the 400 body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RequestError {
    NoStakes,
    TooManyStakes(usize),
    /// Not a bech32 stake address at all.
    NotAStake {
        stake: String,
        reason: String,
    },
    /// A script stake credential — a contract, not a wallet.
    ScriptStake(String),
    NotMainnet(String),
    Duplicate(String),
    ZeroWindow,
    WindowTooLong {
        asked: u64,
        max: u64,
    },
}

impl std::fmt::Display for RequestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RequestError::NoStakes => write!(f, "stakes: at least one stake address is required"),
            RequestError::TooManyStakes(n) => write!(
                f,
                "stakes: {n} given, at most {MAX_STAKES_PER_REQUEST} per request"
            ),
            RequestError::NotAStake { stake, reason } => {
                write!(
                    f,
                    "stakes: {stake} is not a bech32 stake address ({reason})"
                )
            }
            RequestError::ScriptStake(s) => write!(
                f,
                "stakes: {s} is a script stake credential — a contract, not a wallet"
            ),
            RequestError::NotMainnet(s) => write!(f, "stakes: {s} is not a mainnet stake address"),
            RequestError::Duplicate(s) => write!(f, "stakes: {s} appears more than once"),
            RequestError::ZeroWindow => write!(f, "window_days: must be at least 1"),
            RequestError::WindowTooLong { asked, max } => {
                write!(f, "window_days: {asked} exceeds the maximum of {max}")
            }
        }
    }
}

/// Validate a request against the contract: 1..=50 distinct mainnet key
/// stake addresses, a window of 1..=`max_window_days` (default 180).
pub fn validate(req: &Request, max_window_days: u64) -> Result<Validated, RequestError> {
    if req.stakes.is_empty() {
        return Err(RequestError::NoStakes);
    }
    if req.stakes.len() > MAX_STAKES_PER_REQUEST {
        return Err(RequestError::TooManyStakes(req.stakes.len()));
    }
    let window_days = req.window_days.unwrap_or(DEFAULT_WINDOW_DAYS);
    if window_days == 0 {
        return Err(RequestError::ZeroWindow);
    }
    if window_days > max_window_days {
        return Err(RequestError::WindowTooLong {
            asked: window_days,
            max: max_window_days,
        });
    }
    let mut seen = HashSet::new();
    let mut stakes = Vec::with_capacity(req.stakes.len());
    for raw in &req.stakes {
        let stake = canonical_stake(raw)?;
        if !seen.insert(stake.clone()) {
            return Err(RequestError::Duplicate(raw.clone()));
        }
        stakes.push(stake);
    }
    Ok(Validated {
        stakes,
        window_days,
    })
}

/// A key-hash mainnet stake address, re-encoded canonically (bech32 is case
/// insensitive; the echo in `counts` should not depend on how it was typed).
fn canonical_stake(raw: &str) -> Result<String, RequestError> {
    let not_a_stake = |reason: &str| RequestError::NotAStake {
        stake: raw.to_string(),
        reason: reason.to_string(),
    };
    let addr = Address::from_bech32(raw.trim()).map_err(|e| not_a_stake(&format!("{e}")))?;
    let Address::Stake(sa) = addr else {
        return Err(not_a_stake("a payment address, not a stake address"));
    };
    if sa.network() != Network::Mainnet {
        return Err(RequestError::NotMainnet(raw.to_string()));
    }
    if matches!(sa.payload(), StakePayload::Script(_)) {
        return Err(RequestError::ScriptStake(raw.to_string()));
    }
    sa.to_bech32().map_err(|e| not_a_stake(&format!("{e}")))
}

/// `202` body.
#[derive(Debug, Serialize)]
pub struct Accepted {
    pub job: String,
    pub stakes: usize,
    pub window_days: u64,
}

/// One stake's answer.
#[derive(Debug, Clone, Serialize)]
pub struct StakeCount {
    pub stake: String,
    pub qualifying_txs: u32,
    pub by_kind: ByKind,
}

/// The `state` field of a job status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StateLabel {
    Queued,
    Running,
    Done,
    Failed,
}

/// `GET /qualifying/{job}` body — the contract shape, every field always
/// present.
#[derive(Debug, Clone, Serialize)]
pub struct JobStatus {
    pub job: String,
    pub state: StateLabel,
    pub error: Option<String>,
    pub window_days: u64,
    pub from_slot: Option<u64>,
    pub to_slot: Option<u64>,
    /// Empty until `done`; then one entry per stake asked, zeros included.
    pub counts: Vec<StakeCount>,
}

/// Where a job is. Each state carries only what it can know — the counts and
/// the slot range exist only once the sweep has run.
#[derive(Debug, Clone)]
enum Outcome {
    Queued,
    Running,
    Done {
        from_slot: u64,
        to_slot: u64,
        counts: Vec<StakeCount>,
    },
    Failed {
        error: String,
    },
}

impl Outcome {
    fn is_terminal(&self) -> bool {
        matches!(self, Outcome::Done { .. } | Outcome::Failed { .. })
    }
}

struct Cell {
    outcome: Outcome,
    /// When it became terminal — the expiry clock.
    finished: Option<Instant>,
}

pub struct Job {
    id: String,
    stakes: Vec<String>,
    window_days: u64,
    cell: Mutex<Cell>,
}

impl Job {
    fn new(id: String, v: Validated) -> Self {
        Self {
            id,
            stakes: v.stakes,
            window_days: v.window_days,
            cell: Mutex::new(Cell {
                outcome: Outcome::Queued,
                finished: None,
            }),
        }
    }

    fn set(&self, outcome: Outcome) {
        let mut c = self.cell.lock().expect("activity job");
        if outcome.is_terminal() {
            c.finished = Some(Instant::now());
        }
        c.outcome = outcome;
    }

    fn expired(&self, now: Instant) -> bool {
        self.cell
            .lock()
            .expect("activity job")
            .finished
            .is_some_and(|at| now.duration_since(at) > KEEP_FINISHED)
    }

    pub fn accepted(&self) -> Accepted {
        Accepted {
            job: self.id.clone(),
            stakes: self.stakes.len(),
            window_days: self.window_days,
        }
    }

    pub fn status(&self) -> JobStatus {
        let c = self.cell.lock().expect("activity job");
        let (state, error, from_slot, to_slot, counts) = match &c.outcome {
            Outcome::Queued => (StateLabel::Queued, None, None, None, Vec::new()),
            Outcome::Running => (StateLabel::Running, None, None, None, Vec::new()),
            Outcome::Done {
                from_slot,
                to_slot,
                counts,
            } => (
                StateLabel::Done,
                None,
                Some(*from_slot),
                Some(*to_slot),
                counts.clone(),
            ),
            Outcome::Failed { error } => (
                StateLabel::Failed,
                Some(error.clone()),
                None,
                None,
                Vec::new(),
            ),
        };
        JobStatus {
            job: self.id.clone(),
            state,
            error,
            window_days: self.window_days,
            from_slot,
            to_slot,
            counts,
        }
    }
}

#[derive(Clone)]
pub struct Registry {
    jobs: Arc<Mutex<HashMap<String, Arc<Job>>>>,
    tx: mpsc::Sender<Arc<Job>>,
    max_window_days: u64,
    queued: Arc<AtomicUsize>,
}

impl Registry {
    /// Spawn the `sieve-activity` lane.
    pub fn start(cfg: Config) -> Result<Self> {
        let (tx, rx) = mpsc::channel::<Arc<Job>>();
        let queued = Arc::new(AtomicUsize::new(0));
        let max_window_days = cfg.max_window_days;
        spawn_lane(cfg, rx, Arc::clone(&queued))?;
        Ok(Self {
            jobs: Arc::new(Mutex::new(HashMap::new())),
            tx,
            max_window_days,
            queued,
        })
    }

    pub fn max_window_days(&self) -> u64 {
        self.max_window_days
    }

    /// Jobs waiting for a sweep.
    pub fn queue_depth(&self) -> usize {
        self.queued.load(Ordering::Relaxed)
    }

    /// Queue a validated request. Every request is its own job — the lane
    /// does the coalescing, so there is nothing to join here.
    pub fn submit(&self, v: Validated) -> Result<Arc<Job>> {
        let job = Arc::new(Job::new(new_job_id(), v));
        let mut jobs = self.jobs.lock().expect("activity registry");
        let now = Instant::now();
        jobs.retain(|_, j| !j.expired(now));
        jobs.insert(job.id.clone(), Arc::clone(&job));
        self.queued.fetch_add(1, Ordering::Relaxed);
        self.tx
            .send(Arc::clone(&job))
            .context("sieve-activity lane is gone")?;
        Ok(job)
    }

    /// A job's status, or `None` for an unknown or expired id.
    pub fn status(&self, id: &str) -> Option<JobStatus> {
        let mut jobs = self.jobs.lock().expect("activity registry");
        let now = Instant::now();
        jobs.retain(|_, j| !j.expired(now));
        jobs.get(id).map(|j| j.status())
    }
}

/// An opaque, unguessable-enough job id: per-process randomness from std's
/// hasher seed, plus a sequence number so two ids can never collide.
fn new_job_id() -> String {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let mut h = RandomState::new().build_hasher();
    h.write_u64(seq);
    h.write_u128(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0),
    );
    let r = h.finish();
    format!("q{r:016x}{seq:x}")
}

/// Take the next sweep's jobs off the front of the queue: whole jobs, in
/// order, while the distinct stakes stay within `cap`. Always at least one
/// job, so a cap below a request's size cannot wedge the lane.
fn take_sweep<T>(
    pending: &mut VecDeque<T>,
    cap: usize,
    stakes: impl Fn(&T) -> &[String],
) -> Vec<T> {
    let mut batch = Vec::new();
    let mut distinct: HashSet<String> = HashSet::new();
    while let Some(next) = pending.front() {
        let added = stakes(next)
            .iter()
            .filter(|s| !distinct.contains(*s))
            .count();
        if !batch.is_empty() && distinct.len() + added > cap {
            break;
        }
        distinct.extend(stakes(next).iter().cloned());
        batch.push(pending.pop_front().expect("front exists"));
    }
    batch
}

fn spawn_lane(cfg: Config, rx: mpsc::Receiver<Arc<Job>>, queued: Arc<AtomicUsize>) -> Result<()> {
    const NAME: &str = "sieve-activity";
    std::thread::Builder::new()
        .name(NAME.into())
        .spawn(move || {
            let mut pending: VecDeque<Arc<Job>> = VecDeque::new();
            loop {
                if pending.is_empty() {
                    match rx.recv() {
                        Ok(job) => pending.push_back(job),
                        Err(_) => break,
                    }
                }
                // Gather window, then drain: near-simultaneous requests ride
                // one sweep instead of the first leaving alone.
                std::thread::sleep(GATHER);
                while let Ok(job) = rx.try_recv() {
                    pending.push_back(job);
                }
                let batch = take_sweep(&mut pending, cfg.sweep_stakes, |j| &j.stakes);
                queued.fetch_sub(batch.len(), Ordering::Relaxed);
                let started = Instant::now();
                let stakes: usize = batch.iter().map(|j| j.stakes.len()).sum();
                tracing::info!(
                    lane = NAME,
                    jobs = batch.len(),
                    stakes,
                    left = pending.len(),
                    "sweep starting"
                );
                if let Err(e) = run_sweep(&cfg, &batch) {
                    tracing::error!(lane = NAME, "qualifying sweep failed: {e:#}");
                    for job in &batch {
                        job.set(Outcome::Failed {
                            error: format!("{e:#}"),
                        });
                    }
                } else {
                    tracing::info!(
                        lane = NAME,
                        secs = format!("{:.1}", started.elapsed().as_secs_f64()),
                        "sweep done"
                    );
                }
            }
        })
        .with_context(|| format!("spawning {NAME}"))?;
    Ok(())
}

/// The slot a window of `days` reaches back to from `now`.
fn window_floor(now: u64, days: u64) -> u64 {
    now.saturating_sub(days * 86_400).max(SHELLEY_START_SLOT)
}

/// ONE sweep for every stake in the batch, then each job's counts filtered to
/// its own window. The read reaches back to the batch's longest window.
fn run_sweep(cfg: &Config, batch: &[Arc<Job>]) -> Result<()> {
    for job in batch {
        job.set(Outcome::Running);
    }
    let now = now_slot();

    // Distinct stakes across the batch, each one target in the sweep.
    let mut index: HashMap<&str, usize> = HashMap::new();
    let mut targets: Vec<excavate::BatchTarget> = Vec::new();
    let floor = batch
        .iter()
        .map(|j| window_floor(now, j.window_days))
        .min()
        .unwrap_or(now);
    for stake in batch.iter().flat_map(|j| &j.stakes) {
        if index.contains_key(stake.as_str()) {
            continue;
        }
        let creds = target::parse(stake)
            .with_context(|| format!("parsing {stake}"))?
            .creds;
        index.insert(stake, targets.len());
        targets.push(excavate::BatchTarget {
            creds: creds.iter().map(|c| c.bytes).collect(),
            scan_from_slot: floor,
            // Count-only: nothing is classified against held UTxOs.
            seed_owned: HashMap::new(),
        });
    }

    let quiet = |_: Progress<'_>| {};
    let (found, to_slot) = excavate::scan_batch(
        &cfg.immutable,
        Some(&cfg.tail_db),
        &targets,
        excavate::ScanRange {
            from_slot: floor,
            to_slot: None,
        },
        cfg.threads,
        &quiet,
    )?;
    // Each target's own credentials seed its key set — the stake key hash,
    // which also catches a tx signed only by the stake key (a delegation or
    // withdrawal riding along with a market action).
    let evidence: Vec<Vec<qualify::Evidence>> = found
        .iter()
        .zip(&targets)
        .map(|(f, t)| qualify::evidence(f, &t.creds))
        .collect();

    // One market-ledger question for the whole batch.
    let hashes: Vec<String> = evidence
        .iter()
        .flatten()
        .map(|e| hex::encode(e.hash))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let facts = crate::market::lookup_facts(&cfg.market_db, &hashes).with_context(|| {
        format!(
            "market-ledger unreadable at {} — refusing to count without marketplace events",
            cfg.market_db.display()
        )
    })?;

    let allow = qualify::allow_list();
    for job in batch {
        let from_slot = window_floor(now, job.window_days);
        let counts = job
            .stakes
            .iter()
            .map(|stake| {
                let t = qualify::tally(
                    &evidence[index[stake.as_str()]],
                    &facts,
                    &Wallet { stake },
                    from_slot,
                    allow,
                );
                StakeCount {
                    stake: stake.clone(),
                    qualifying_txs: t.qualifying_txs,
                    by_kind: t.by_kind,
                }
            })
            .collect();
        job.set(Outcome::Done {
            from_slot,
            to_slot,
            counts,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const STAKE: &str = "stake1u9af4pdvysr7ysqm3n0l2j2slkzlrvkz8ks8gn8mwy77rrsawvqey";

    fn req(stakes: Vec<String>, window_days: Option<u64>) -> Request {
        Request {
            stakes,
            window_days,
        }
    }

    #[test]
    fn a_good_request_defaults_to_180_days() {
        let v = validate(&req(vec![STAKE.into()], None), 730).expect("valid");
        assert_eq!(v.window_days, 180);
        assert_eq!(v.stakes, vec![STAKE.to_string()]);
    }

    #[test]
    fn fifty_one_stakes_is_refused() {
        let stakes = vec![STAKE.to_string(); 51];
        assert_eq!(
            validate(&req(stakes, None), 730),
            Err(RequestError::TooManyStakes(51))
        );
    }

    #[test]
    fn no_stakes_is_refused() {
        assert_eq!(
            validate(&req(vec![], None), 730),
            Err(RequestError::NoStakes)
        );
    }

    #[test]
    fn a_bad_stake_is_refused() {
        assert!(matches!(
            validate(&req(vec!["stake1nonsense".into()], None), 730),
            Err(RequestError::NotAStake { .. })
        ));
        // A payment address is bech32 but not a stake address.
        assert!(matches!(
            validate(
                &req(
                    vec!["addr1v9srzmt3s3h98jdy6e08jm2605s5yjfhjt0dg0na4e77yssehvg4s".into()],
                    None
                ),
                730
            ),
            Err(RequestError::NotAStake { .. })
        ));
    }

    #[test]
    fn a_duplicate_stake_is_refused() {
        assert!(matches!(
            validate(&req(vec![STAKE.into(), STAKE.into()], None), 730),
            Err(RequestError::Duplicate(_))
        ));
    }

    #[test]
    fn the_window_must_be_one_to_max() {
        assert_eq!(
            validate(&req(vec![STAKE.into()], Some(0)), 730),
            Err(RequestError::ZeroWindow)
        );
        assert_eq!(
            validate(&req(vec![STAKE.into()], Some(731)), 730),
            Err(RequestError::WindowTooLong {
                asked: 731,
                max: 730
            })
        );
        assert!(validate(&req(vec![STAKE.into()], Some(730)), 730).is_ok());
        assert!(validate(&req(vec![STAKE.into()], Some(1)), 730).is_ok());
    }

    /// Field names are the contract — assert them, not just that it encodes.
    #[test]
    fn a_done_job_serialises_to_the_contract_shape() {
        let job = Job::new(
            "q1".into(),
            Validated {
                stakes: vec![STAKE.into()],
                window_days: 180,
            },
        );
        job.set(Outcome::Done {
            from_slot: 100,
            to_slot: 200,
            counts: vec![StakeCount {
                stake: STAKE.into(),
                qualifying_txs: 3,
                by_kind: ByKind {
                    dex: 2,
                    nft_buy: 1,
                    ..ByKind::default()
                },
            }],
        });
        let v: serde_json::Value = serde_json::to_value(job.status()).expect("serialises");
        let obj = v.as_object().expect("object");
        let mut keys: Vec<&str> = obj.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "counts",
                "error",
                "from_slot",
                "job",
                "state",
                "to_slot",
                "window_days"
            ]
        );
        assert_eq!(v["job"], "q1");
        assert_eq!(v["state"], "done");
        assert!(v["error"].is_null());
        assert_eq!(v["window_days"], 180);
        assert_eq!(v["from_slot"], 100);
        assert_eq!(v["to_slot"], 200);
        let count = &v["counts"][0];
        let mut ckeys: Vec<&str> = count
            .as_object()
            .expect("count object")
            .keys()
            .map(String::as_str)
            .collect();
        ckeys.sort_unstable();
        assert_eq!(ckeys, ["by_kind", "qualifying_txs", "stake"]);
        assert_eq!(count["stake"], STAKE);
        assert_eq!(count["qualifying_txs"], 3);
        let mut kinds: Vec<&str> = count["by_kind"]
            .as_object()
            .expect("by_kind object")
            .keys()
            .map(String::as_str)
            .collect();
        kinds.sort_unstable();
        assert_eq!(
            kinds,
            [
                "dex",
                "listing",
                "nft_buy",
                "nft_sale",
                "offer",
                "other_market"
            ],
            "every kind present, zeros included"
        );
        assert_eq!(count["by_kind"]["dex"], 2);
        assert_eq!(count["by_kind"]["offer"], 0);
    }

    #[test]
    fn a_queued_job_has_nulls_and_no_counts() {
        let job = Job::new(
            "q2".into(),
            Validated {
                stakes: vec![STAKE.into()],
                window_days: 30,
            },
        );
        let v: serde_json::Value = serde_json::to_value(job.status()).expect("serialises");
        assert_eq!(v["state"], "queued");
        assert!(v["from_slot"].is_null());
        assert!(v["to_slot"].is_null());
        assert!(v["error"].is_null());
        assert_eq!(v["counts"].as_array().map(Vec::len), Some(0));

        job.set(Outcome::Failed {
            error: "chunk store went away".into(),
        });
        let v: serde_json::Value = serde_json::to_value(job.status()).expect("serialises");
        assert_eq!(v["state"], "failed");
        assert_eq!(v["error"], "chunk store went away");
    }

    #[test]
    fn the_accepted_body_matches_the_contract() {
        let job = Job::new(
            "q3".into(),
            Validated {
                stakes: vec![STAKE.into()],
                window_days: 90,
            },
        );
        let v: serde_json::Value = serde_json::to_value(job.accepted()).expect("serialises");
        assert_eq!(v["job"], "q3");
        assert_eq!(v["stakes"], 1);
        assert_eq!(v["window_days"], 90);
    }

    /// A backlog splits into several sweeps, whole jobs and in order.
    #[test]
    fn a_backlog_splits_at_the_sweep_cap() {
        let job = |prefix: &str, n: usize| -> Vec<String> {
            (0..n).map(|i| format!("{prefix}{i}")).collect()
        };
        let mut pending: VecDeque<Vec<String>> =
            VecDeque::from([job("a", 50), job("b", 50), job("c", 50)]);
        let first = take_sweep(&mut pending, 120, |j| j.as_slice());
        assert_eq!(first.len(), 2, "a third job of 50 would make 150 > 120");
        assert_eq!(pending.len(), 1);
        let second = take_sweep(&mut pending, 120, |j| j.as_slice());
        assert_eq!(second.len(), 1);
        assert!(pending.is_empty());
    }

    /// The same stake asked for by two jobs is one target, not two, so it
    /// does not count against the cap twice.
    #[test]
    fn shared_stakes_count_once_against_the_cap() {
        let same: Vec<String> = (0..50).map(|i| format!("s{i}")).collect();
        let mut pending = VecDeque::from([same.clone(), same.clone(), same]);
        assert_eq!(take_sweep(&mut pending, 50, |j| j.as_slice()).len(), 3);
    }

    #[test]
    fn a_cap_below_one_request_still_makes_progress() {
        let mut pending = VecDeque::from([vec!["a".to_string(), "b".to_string()]]);
        assert_eq!(take_sweep(&mut pending, 1, |j| j.as_slice()).len(), 1);
    }

    #[test]
    fn finished_jobs_expire_and_live_ones_do_not() {
        let job = Job::new(
            "q4".into(),
            Validated {
                stakes: vec![STAKE.into()],
                window_days: 30,
            },
        );
        let later = Instant::now() + KEEP_FINISHED + Duration::from_secs(1);
        assert!(!job.expired(later), "queued work never expires");
        job.set(Outcome::Done {
            from_slot: 0,
            to_slot: 0,
            counts: Vec::new(),
        });
        assert!(!job.expired(Instant::now()), "kept for the hour");
        assert!(job.expired(later));
    }

    #[test]
    fn job_ids_are_distinct() {
        let a = new_job_id();
        let b = new_job_id();
        assert_ne!(a, b);
        assert!(a.starts_with('q'));
    }
}
