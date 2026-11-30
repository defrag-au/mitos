//! `serve` — the hosted read surface over the sieve (the market-ledger serve
//! pattern: axum, loopback listen, CF tunnel in front, bearer-gated data
//! routes, `/health` open, tokio confined to [`run`]).
//!
//! Surface:
//! - `GET  /health` — open.
//! - `GET  /flows/{target}/tx/{hash}` — ONE row by hash, plus how many sit
//!   either side of it. Keyed off the primary key, so a transaction deep in a
//!   wallet's history costs the same as its newest one — which paging could
//!   not offer, and which is what a shared link needs.
//! - `GET  /flows/{target}` — cached rows newest-first (`?limit`,
//!   `?before_slot` pagination) + wallet meta + any job state.
//! - `POST /flows/{target}/refresh` — start (or join) an excavation.
//! - `GET  /flows/{target}/events` — SSE job progress until terminal.
//! - `POST /qualifying` — queue a batched, count-only qualifying-transaction
//!   job for up to 50 stakes (the `sieve-activity` lane, `activity.rs`).
//! - `GET  /qualifying/{job}` — that job's state and, once done, its counts.
//!
//! The intended consumer is a CF Worker holding the bearer token and doing
//! user-level gating (wallet signature + holding check) on its own side —
//! this service never sees end users.

mod activity;
mod auth;
mod cache;
mod db;
mod handlers;
mod jobs;

use std::path::PathBuf;
use std::time::Instant;

use anyhow::{Context, Result};
use axum::Router;
use axum::http::{Method, header};
use axum::routing::{get, post};
use tower_http::cors::{Any, CorsLayer};

#[derive(clap::Args, Debug)]
pub struct ServeArgs {
    /// Listen address. Keep it loopback; external access goes through a CF
    /// tunnel (market-ledger.defrag.cc pattern).
    #[arg(long, env = "WALLET_SIEVE_LISTEN", default_value = "127.0.0.1:8184")]
    listen: String,

    /// Cache sqlite path (created if missing).
    #[arg(long, default_value = "sieve-cache.db")]
    db: PathBuf,

    /// Immutable DB dir the excavations scan.
    #[arg(long)]
    immutable: PathBuf,

    /// tx-index dir (base.idx + segments/) for sender resolution — the
    /// index `tx-index-refresh` maintains beside the chunk store. Unusable
    /// = the decode+hash sweep, with a warning per resolve.
    #[arg(long, default_value = "/opt/tx-index/mainnet")]
    index_dir: PathBuf,

    /// Threads per excavation (one excavation runs at a time).
    #[arg(long, default_value_t = 10)]
    scan_threads: usize,

    /// Chain-tail spool sqlite (raw block CBOR beyond the last complete
    /// chunk, maintained by the built-in follower).
    #[arg(long, default_value = "tail.db")]
    tail_db: PathBuf,

    /// N2N peer for the tail follower.
    #[arg(
        long,
        env = "WALLET_SIEVE_PEER",
        default_value = "backbone.cardano.iog.io:3001"
    )]
    peer: String,

    /// Network magic (mainnet).
    #[arg(long, default_value_t = 764_824_073)]
    magic: u64,

    /// market-ledger sqlite (read-only) for venue/sale labels. A path that
    /// doesn't exist simply disables the enrichment.
    #[arg(long, default_value = "/opt/market-ledger/market-ledger.db")]
    market_db: PathBuf,

    /// Days of history a COLD excavation publishes before backfilling the
    /// rest. The chain is heavily front-loaded — a year is ~13 GB against
    /// 219 GB total — so this is the difference between rows in seconds and
    /// rows in a minute. `0` disables the split and sweeps everything once.
    #[arg(long, default_value_t = 365)]
    initial_window_days: u64,

    /// Longest window still served by the SHALLOW lane.
    ///
    /// Scans run in two lanes so a newcomer wanting 30 days never queues
    /// behind somebody's full-chain backfill. A sweep is chain-size-bound —
    /// ~3 GB for 90 days against 219 GB for everything — so the deep lane can
    /// hold a batch for minutes while the shallow one turns requests around in
    /// seconds. Both lanes still coalesce, so concurrency costs sweeps, not
    /// users.
    ///
    /// `0` puts every request in one lane (the old behaviour).
    #[arg(long, default_value_t = 90)]
    shallow_max_days: u64,

    /// Ceiling for the row cache, in GiB. `0` disables eviction.
    ///
    /// Nothing else bounds it: every address ever looked up is kept forever,
    /// and the distribution is savage — ordinary wallets cost 1–3 MB while a
    /// single exchange address cost 780 MB and 98% of the cache. So the
    /// ceiling has to be on BYTES, not on a wallet count.
    #[arg(long, default_value_t = 8)]
    cache_max_gib: u64,

    /// Hours a wallet stays un-evictable after somebody last asked for it.
    ///
    /// Evicting something in active use spends a full re-scan to reclaim a
    /// few hundred MB, so the janitor sits over budget and complains instead.
    #[arg(long, default_value_t = 48)]
    cache_protect_hours: u64,

    /// Rows past which the backfill abandons a wallet. `0` disables the cap.
    ///
    /// Aimed at exchange and script addresses, whose deep history costs a
    /// full-chain read and hundreds of MB for a feed nobody can scroll. The
    /// margin is wide on purpose: the largest genuine wallet observed here
    /// held 3,578 rows against an exchange's 1,129,026 — three orders of
    /// magnitude, so this sits far above any real user.
    #[arg(long, default_value_t = 50_000)]
    max_wallet_rows: u64,

    /// Longest `window_days` a `POST /qualifying` request may ask for.
    #[arg(long, default_value_t = 730)]
    qualifying_max_window_days: u64,

    /// Distinct stakes per `sieve-activity` sweep. A backlog beyond this
    /// splits into several sweeps; never fewer than one request's 50.
    #[arg(long, default_value_t = 500)]
    qualifying_sweep_stakes: usize,

    /// Prometheus textfile for the Alloy `textfile` collector. Empty disables.
    #[arg(long, default_value = "/var/lib/alloy/textfile/wallet-sieve.prom")]
    metrics_textfile: String,
}

#[derive(Clone)]
pub struct AppState {
    pub db_path: PathBuf,
    pub registry: jobs::Registry,
    /// The `sieve-activity` lane's jobs.
    pub activity: activity::Registry,
    pub started: Instant,
    /// Wallets asked for since the janitor's last pass — the eviction order.
    pub seen: cache::Seen,
}

fn router(state: AppState, token: auth::AuthToken) -> Router {
    let gated = Router::new()
        .route("/flows/{target}", get(handlers::flows))
        .route("/flows/{target}/tx/{hash}", get(handlers::flow_tx))
        .route("/flows/{target}/refresh", post(handlers::refresh))
        .route("/flows/{target}/events", get(handlers::events))
        .route("/qualifying", post(handlers::submit_qualifying))
        .route("/qualifying/{job}", get(handlers::qualifying_status))
        .layer(axum::middleware::from_fn_with_state(
            token,
            auth::require_auth,
        ));
    Router::new()
        .route("/health", get(handlers::health))
        .merge(gated)
        .layer(
            // Wildcard origin is fine: bearer-in-header, no cookies.
            CorsLayer::new()
                .allow_origin(Any)
                .allow_methods([Method::GET, Method::POST])
                .allow_headers([header::AUTHORIZATION, header::CONTENT_TYPE]),
        )
        .with_state(state)
}

pub fn run(args: ServeArgs) -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let token = auth::AuthToken::from_env();
    let registry = jobs::Registry::start(jobs::Config {
        db_path: args.db.clone(),
        immutable: args.immutable.clone(),
        index_dir: args.index_dir.clone(),
        tail_db: args.tail_db.clone(),
        market_db: args.market_db.clone(),
        // Slots are seconds on Shelley, so a day is 86,400 of them.
        initial_window_slots: (args.initial_window_days > 0)
            .then(|| args.initial_window_days * 86_400),
        threads: args.scan_threads,
        shallow_max_days: args.shallow_max_days,
        max_wallet_rows: match args.max_wallet_rows {
            0 => u64::MAX,
            n => n,
        },
    })?;
    let activity = activity::Registry::start(activity::Config {
        immutable: args.immutable.clone(),
        tail_db: args.tail_db.clone(),
        market_db: args.market_db.clone(),
        threads: args.scan_threads,
        max_window_days: args.qualifying_max_window_days,
        sweep_stakes: args
            .qualifying_sweep_stakes
            .max(activity::MAX_STAKES_PER_REQUEST),
    })?;
    crate::tail::spawn(
        args.immutable.clone(),
        args.tail_db.clone(),
        args.peer.clone(),
        args.magic,
    )?;
    // Batch refresh: when coverage advances (a Mithril refresh landed, or the
    // spool is riding the tip), keep the wallets somebody is actually reading
    // current. The worker drains them into ONE sweep of the new chunks.
    //
    // Wallets nobody has asked for recently are deliberately NOT swept. Their
    // cursor is where they stopped, so the first request for one reads the
    // whole gap in a single pass (`run_batch_jobs` starts at
    // `scanned_to_slot + 1`) — lazy catch-up, at the moment somebody wants the
    // answer rather than every batch forever. "Recently" is the same window
    // the cache janitor refuses to evict: a wallet in active use is the one
    // worth both protecting and keeping warm.
    {
        let registry = registry.clone();
        let db_path = args.db.clone();
        let tail_db = args.tail_db.clone();
        let immutable = args.immutable.clone();
        let active_hours = args.cache_protect_hours;
        std::thread::Builder::new()
            .name("refresh-watcher".into())
            .spawn(move || {
                // Coverage = max(chunk end, spool tip). Whenever it advances
                // meaningfully — a Mithril refresh OR just the spool riding
                // the tip — one batch sweep updates every cached wallet.
                const MIN_ADVANCE_SLOTS: u64 = 600;
                let mut last_cover: Option<u64> = None;
                loop {
                    std::thread::sleep(std::time::Duration::from_secs(600));
                    let chunk_end = crate::scan::list_chunks(&immutable, 0)
                        .ok()
                        .and_then(|c| c.last().copied())
                        .map(|n| (n + 1) * mitos_chain_walk::mithril::CHUNK_SLOTS - 1);
                    let spool_tip = crate::tail::open_ro(&tail_db).ok().and_then(|c| {
                        c.query_row("SELECT MAX(slot) FROM tail_blocks", [], |r| {
                            r.get::<_, Option<u64>>(0)
                        })
                        .ok()
                        .flatten()
                    });
                    let Some(cover) = chunk_end.max(spool_tip) else {
                        continue;
                    };
                    match last_cover {
                        None => last_cover = Some(cover),
                        Some(prev) if cover >= prev + MIN_ADVANCE_SLOTS => {
                            last_cover = Some(cover);
                            let cutoff = cache::now_unix().saturating_sub(active_hours * 3600);
                            let all = db::open_ro(&db_path)
                                .and_then(|c| db::list_wallets(&c))
                                .unwrap_or_default();
                            let (wallets, dormant) = batch_roster(all, cutoff);
                            tracing::info!(
                                cover,
                                wallets = wallets.len(),
                                dormant,
                                "coverage advanced — queueing batch refresh"
                            );
                            for (canonical, display) in wallets {
                                let _ = registry.enqueue_refresh(&display, &canonical);
                            }
                        }
                        _ => {}
                    }
                }
            })
            .context("spawning refresh watcher")?;
    }

    let seen = cache::Seen::default();
    cache::spawn(
        cache::Config {
            db_path: args.db.clone(),
            budget_bytes: args.cache_max_gib * 1024 * 1024 * 1024,
            protect: std::time::Duration::from_secs(args.cache_protect_hours * 3600),
            textfile: (!args.metrics_textfile.is_empty())
                .then(|| PathBuf::from(&args.metrics_textfile)),
            interval: std::time::Duration::from_secs(300),
        },
        seen.clone(),
    )?;

    let state = AppState {
        db_path: args.db.clone(),
        registry,
        activity,
        started: Instant::now(),
        seen,
    };
    let rt = tokio::runtime::Runtime::new().context("building tokio runtime")?;
    rt.block_on(async move {
        let app = router(state, token);
        let listener = tokio::net::TcpListener::bind(&args.listen)
            .await
            .with_context(|| format!("binding {}", args.listen))?;
        tracing::info!(
            listen = %args.listen,
            db = %args.db.display(),
            immutable = %args.immutable.display(),
            "wallet-sieve serve up"
        );
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = tokio::signal::ctrl_c().await;
                tracing::info!("shutting down");
            })
            .await
            .context("server error")
    })
}

/// The wallets a coverage-advance batch should keep current, and how many it
/// leaves alone.
///
/// A dormant wallet is not dropped from the cache — it is caught up lazily,
/// because its cursor is where it stopped and the next read scans from there
/// to the tip in one pass. Sweeping it here instead rewrites rows nobody is
/// waiting for, every batch.
fn batch_roster(
    wallets: Vec<(String, String, Option<u64>)>,
    cutoff: u64,
) -> (Vec<(String, String)>, usize) {
    let total = wallets.len();
    let active: Vec<(String, String)> = wallets
        .into_iter()
        .filter(|(_, _, seen)| seen.is_some_and(|s| s >= cutoff))
        .map(|(canonical, display, _)| (canonical, display))
        .collect();
    let dormant = total - active.len();
    (active, dormant)
}

#[cfg(test)]
mod tests {
    use super::batch_roster;

    fn wallet(id: &str, seen: Option<u64>) -> (String, String, Option<u64>) {
        (id.to_string(), format!("stake-{id}"), seen)
    }

    #[test]
    fn only_recently_requested_wallets_stay_in_the_batch() {
        let wallets = vec![
            wallet("active", Some(1_000)),
            wallet("stale", Some(999)),
            wallet("never", None),
        ];
        let (active, dormant) = batch_roster(wallets, 1_000);
        assert_eq!(
            active,
            vec![("active".to_string(), "stake-active".to_string())]
        );
        assert_eq!(
            dormant, 2,
            "stale and never-read are left to catch up lazily"
        );
    }
}
