//! `/health` and `/events` handlers.

use axum::Json;
use axum::extract::{Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use market_ledger_wire::{EventKind, PriceBasis};
use serde::{Deserialize, Serialize};

use super::AppState;
use super::query::{Cursor, EventFilter, LedgerRow};
use super::{encode, query};

/// Handler errors → JSON `{"error": …}` with a mapped status.
pub enum ApiError {
    BadRequest(String),
    Internal(anyhow::Error),
}

impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        ApiError::Internal(e)
    }
}

#[derive(Serialize)]
struct ErrorBody {
    error: String,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, message) = match self {
            ApiError::BadRequest(m) => (StatusCode::BAD_REQUEST, m),
            ApiError::Internal(e) => {
                tracing::error!("internal error: {e:#}");
                (StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
            }
        };
        (status, Json(ErrorBody { error: message })).into_response()
    }
}

pub async fn health(State(state): State<AppState>) -> Result<Response, ApiError> {
    let db = state.db.clone();
    let snapshot = tokio::task::spawn_blocking(move || db.health())
        .await
        .map_err(|e| ApiError::Internal(e.into()))??;
    Ok(Json(snapshot).into_response())
}

#[derive(Debug, Deserialize)]
pub struct EventsParams {
    venue: Option<String>,
    policy: Option<String>,
    asset: Option<String>,
    name: Option<String>,
    kind: Option<String>,
    from_slot: Option<u64>,
    to_slot: Option<u64>,
    limit: Option<u32>,
    cursor: Option<String>,
    format: Option<String>,
}

/// `?format=json` debug body (text-form rows, as stored).
#[derive(Serialize)]
struct EventsJson {
    events: Vec<LedgerRow>,
    next_cursor: Option<String>,
}

fn parse_filter(p: &EventsParams, state: &AppState) -> Result<EventFilter, ApiError> {
    let bad = |m: &str| ApiError::BadRequest(m.to_string());

    if let Some(policy) = &p.policy
        && (policy.len() != 56 || !policy.chars().all(|c| c.is_ascii_hexdigit()))
    {
        return Err(bad("policy must be 56 hex chars"));
    }
    if let Some(asset) = &p.asset {
        if !asset.starts_with("asset1") {
            return Err(bad("asset must be a CIP-14 fingerprint (asset1…)"));
        }
        if p.policy.is_some() {
            return Err(bad("provide either asset or policy(+name), not both"));
        }
    }
    if let Some(name) = &p.name {
        if p.policy.is_none() {
            return Err(bad("name requires policy"));
        }
        if !name.chars().all(|c| c.is_ascii_hexdigit()) || name.len() % 2 != 0 {
            return Err(bad("name must be hex (asset_name_hex)"));
        }
    }

    let mut kinds = Vec::new();
    if let Some(kind_param) = &p.kind {
        for k in kind_param.split(',') {
            match EventKind::from_db_str(k.trim()) {
                Some(kind) => kinds.push(kind.as_db_str()),
                None => return Err(ApiError::BadRequest(format!("unknown kind: {k}"))),
            }
        }
    }

    let cursor = match &p.cursor {
        Some(c) => Some(Cursor::parse(c).ok_or_else(|| bad("malformed cursor"))?),
        None => None,
    };

    Ok(EventFilter {
        venue: p.venue.clone(),
        policy: p.policy.clone(),
        fingerprint: p.asset.clone(),
        asset_name_hex: p.name.clone().map(|n| n.to_lowercase()),
        kinds,
        from_slot: p.from_slot,
        to_slot: p.to_slot,
        cursor,
        limit: p.limit.unwrap_or(state.default_limit).min(state.max_limit),
    })
}

pub async fn events(
    State(state): State<AppState>,
    Query(params): Query<EventsParams>,
) -> Result<Response, ApiError> {
    let filter = parse_filter(&params, &state)?;
    let db = state.db.clone();
    let (rows, next) = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
        let conn = db.open_ro()?;
        query::fetch_events(&conn, &filter)
    })
    .await
    .map_err(|e| ApiError::Internal(e.into()))??;

    if params.format.as_deref() == Some("json") {
        return Ok(Json(EventsJson {
            events: rows,
            next_cursor: next.map(|c| c.encode()),
        })
        .into_response());
    }

    let page = encode::build_page(rows, next)?;
    let bytes = market_ledger_wire::encode_events_page(&page)
        .map_err(|e| ApiError::Internal(anyhow::anyhow!("wire encode failed: {e}")))?;
    Ok(([(header::CONTENT_TYPE, "application/octet-stream")], bytes).into_response())
}

/// `/count` response — the single-asset fill count for the filter.
#[derive(Serialize)]
struct CountJson {
    count: u64,
}

/// `GET /count` — a lightweight aggregate (no rows) over the same filter as
/// `/events`: how many single-asset fills match. Used for period-over-period
/// trend baselines (e.g. this 30d vs the prior 30d) where fetching the rows
/// would be wasteful.
pub async fn count(
    State(state): State<AppState>,
    Query(params): Query<EventsParams>,
) -> Result<Response, ApiError> {
    let filter = parse_filter(&params, &state)?;
    let db = state.db.clone();
    let count = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
        let conn = db.open_ro()?;
        query::count_events(&conn, &filter)
    })
    .await
    .map_err(|e| ApiError::Internal(e.into()))??;

    Ok(Json(CountJson { count }).into_response())
}

/// Query for `GET /activity`.
#[derive(Debug, Deserialize)]
pub struct ActivityParams {
    /// Window lengths in days, comma-separated: `days=30,365`. The widest
    /// decides which policies are in the answer.
    days: Option<String>,
    format: Option<String>,
}

/// The windows `/activity` answers when none are asked for: a month, a
/// quarter, a year.
const ACTIVITY_DAYS: [u64; 3] = [30, 90, 365];
/// The most windows one request may ask for, and the widest any may be: each
/// window is three sums over the index, and nothing reads further back than
/// the chain's own history.
const ACTIVITY_MAX_WINDOWS: usize = 6;
const ACTIVITY_MAX_DAYS: u64 = 3_650;

/// Mainnet since Shelley: one slot a second, slot `4_492_800` at unix
/// `1_596_059_091`. The ledger is a mainnet walk, and every window it is
/// asked for starts long after Shelley did.
const SHELLEY_UNIX: i64 = 1_596_059_091;
const SHELLEY_SLOT: u64 = 4_492_800;

/// The slot at `unix`, clamped to Shelley's first.
fn slot_at(unix: i64) -> u64 {
    SHELLEY_SLOT + unix.saturating_sub(SHELLEY_UNIX).max(0) as u64
}

fn parse_activity_days(days: Option<&str>) -> Result<Vec<u64>, ApiError> {
    let Some(days) = days else {
        return Ok(ACTIVITY_DAYS.to_vec());
    };
    let mut out = Vec::new();
    for part in days.split(',') {
        let n: u64 = part
            .trim()
            .parse()
            .map_err(|_| ApiError::BadRequest(format!("days: not a number: {part}")))?;
        if n == 0 || n > ACTIVITY_MAX_DAYS {
            return Err(ApiError::BadRequest(format!(
                "days: each window is 1 to {ACTIVITY_MAX_DAYS} days"
            )));
        }
        out.push(n);
    }
    if out.is_empty() || out.len() > ACTIVITY_MAX_WINDOWS {
        return Err(ApiError::BadRequest(format!(
            "days: 1 to {ACTIVITY_MAX_WINDOWS} windows"
        )));
    }
    out.sort_unstable();
    out.dedup();
    Ok(out)
}

/// `?format=json` debug body for `/activity`.
#[derive(Serialize)]
struct ActivityJson {
    as_of_time: i64,
    as_of_slot: u64,
    windows_secs: Vec<u64>,
    rows: Vec<query::ActivityLine>,
}

/// `GET /activity` — every policy that has traded inside the widest window,
/// with its fills counted per window and its live book beside them.
///
/// The whole market's "is this collection alive" in one small payload, where
/// the alternative is paging every fill in the window through `/events` and
/// every listing through `/listings/scan` to fold the same few numbers. It is
/// one pass over the index, so a consumer calls it on a timer and keeps the
/// answer; it is not a per-page-view query.
pub async fn activity(
    State(state): State<AppState>,
    Query(params): Query<ActivityParams>,
) -> Result<Response, ApiError> {
    let days = parse_activity_days(params.days.as_deref())?;
    let as_of_time = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let as_of_slot = slot_at(as_of_time);
    let windows_secs: Vec<u64> = days.iter().map(|d| d * 86_400).collect();
    let cutoffs: Vec<u64> = windows_secs
        .iter()
        .map(|secs| slot_at(as_of_time.saturating_sub(*secs as i64)))
        .collect();

    let db = state.db.clone();
    let lines = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
        let conn = db.open_ro()?;
        query::fetch_activity(&conn, &cutoffs)
    })
    .await
    .map_err(|e| ApiError::Internal(e.into()))??;

    if params.format.as_deref() == Some("json") {
        return Ok(Json(ActivityJson {
            as_of_time,
            as_of_slot,
            windows_secs,
            rows: lines,
        })
        .into_response());
    }

    let page = encode::build_activity_page(lines, as_of_time, as_of_slot, windows_secs);
    let bytes = market_ledger_wire::encode_activity_page(&page)
        .map_err(|e| ApiError::Internal(anyhow::anyhow!("wire encode failed: {e}")))?;
    Ok(([(header::CONTENT_TYPE, "application/octet-stream")], bytes).into_response())
}

/// Query for `GET /floor-peaks`.
#[derive(Debug, Deserialize)]
pub struct FloorPeaksParams {
    /// How far back the window reaches, days. Default [`FLOOR_PEAK_DAYS`].
    days: Option<u64>,
    /// `ask` (the default) or `buyer`: which price the floors are in.
    #[serde(default)]
    price: PriceBasis,
    format: Option<String>,
}

/// The window `/floor-peaks` answers when none is asked for, and the widest it will replay.
const FLOOR_PEAK_DAYS: u64 = 14;
const FLOOR_PEAK_MAX_DAYS: u64 = 90;

/// `?format=json` debug body for `/floor-peaks`.
#[derive(Serialize)]
struct FloorPeaksJson {
    as_of_time: i64,
    as_of_slot: u64,
    window_secs: u64,
    price: PriceBasis,
    rows: Vec<query::FloorPeakLine>,
}

/// `GET /floor-peaks` — every policy's floor now and the highest it stood in the last `days`.
///
/// "Was this collection's floor at or over X at least once lately", for the whole market and
/// whatever X is: the page carries the peak, and the threshold is the consumer's. Replayed from
/// the events on each call (see [`super::floors`]); a consumer calls it on a timer and keeps
/// the answer.
pub async fn floor_peaks(
    State(state): State<AppState>,
    Query(params): Query<FloorPeaksParams>,
) -> Result<Response, ApiError> {
    let days = params.days.unwrap_or(FLOOR_PEAK_DAYS);
    if days == 0 || days > FLOOR_PEAK_MAX_DAYS {
        return Err(ApiError::BadRequest(format!(
            "days: 1 to {FLOOR_PEAK_MAX_DAYS}"
        )));
    }
    let as_of_time = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let as_of_slot = slot_at(as_of_time);
    let window_secs = days * 86_400;
    let from_slot = slot_at(as_of_time.saturating_sub(window_secs as i64));

    let basis = params.price;
    let db = state.db.clone();
    let lines = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
        let conn = db.open_ro()?;
        query::fetch_floor_peaks(&conn, from_slot, basis)
    })
    .await
    .map_err(|e| ApiError::Internal(e.into()))??;

    if params.format.as_deref() == Some("json") {
        return Ok(Json(FloorPeaksJson {
            as_of_time,
            as_of_slot,
            window_secs,
            price: basis,
            rows: lines,
        })
        .into_response());
    }

    let page = encode::build_floor_peaks_page(lines, as_of_time, as_of_slot, window_secs, basis);
    let bytes = market_ledger_wire::encode_floor_peaks_page(&page)
        .map_err(|e| ApiError::Internal(anyhow::anyhow!("wire encode failed: {e}")))?;
    Ok(([(header::CONTENT_TYPE, "application/octet-stream")], bytes).into_response())
}

#[derive(Debug, Deserialize)]
pub struct ListingsParams {
    policy: Option<String>,
    venue: Option<String>,
    limit: Option<u32>,
    format: Option<String>,
}

/// Query for `GET /listings/scan`.
#[derive(Debug, Deserialize)]
pub struct ScanParams {
    venue: Option<String>,
    /// Resume after this `policy_id`; pair with `after_asset`.
    after_policy: Option<String>,
    after_asset: Option<String>,
    limit: Option<u32>,
}

/// One page of [`ScanParams`], plus the cursor to resume from.
///
/// `next_after_*` are `None` at the end of the scan — that, not an empty page,
/// is how a caller knows it has seen everything. A reconciler acting on a
/// partial scan deletes live rows, so "did I reach the end" has to be an
/// explicit answer rather than something inferred from a short page.
#[derive(Serialize)]
struct ListingsScanJson {
    listings: Vec<crate::store::Listing>,
    next_after_policy: Option<String>,
    next_after_asset: Option<String>,
}

/// `GET /listings/scan` — page the entire listings projection.
///
/// The per-policy `/listings` cannot answer "everything currently listed"
/// without a policy list, and the alternatives for that question are all
/// worse: mitos `utxos_by_address` silently truncates at 100K (it hid ~84K jpg
/// V1 listings and a reconciler built on it deleted live rows), and paging
/// Koios costs ~60s per thousand.
pub async fn listings_scan(
    State(state): State<AppState>,
    Query(params): Query<ScanParams>,
) -> Result<Response, ApiError> {
    let limit = params
        .limit
        .unwrap_or(state.default_limit)
        .min(state.max_limit);
    let venue = params.venue.clone();
    let after = match (&params.after_policy, &params.after_asset) {
        (Some(p), Some(a)) => Some((p.clone(), a.clone())),
        (None, None) => None,
        _ => {
            return Err(ApiError::BadRequest(
                "after_policy and after_asset must be given together".into(),
            ));
        }
    };

    let db = state.db.clone();
    let rows = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
        let conn = db.open_ro()?;
        query::scan_listings(
            &conn,
            venue.as_deref(),
            after.as_ref().map(|(p, a)| (p.as_str(), a.as_str())),
            limit,
        )
    })
    .await
    .map_err(|e| ApiError::Internal(e.into()))??;

    // A full page implies there may be more; a short one is the end. The
    // cursor is the last row seen, so the next page resumes strictly after it.
    let complete = (rows.len() as u32) < limit;
    let cursor = if complete { None } else { rows.last() };
    Ok(Json(ListingsScanJson {
        next_after_policy: cursor.map(|r| r.policy_id.clone()),
        next_after_asset: cursor.map(|r| r.asset_name_hex.clone()),
        listings: rows,
    })
    .into_response())
}

/// `?format=json` debug body for `/listings`.
#[derive(Serialize)]
struct ListingsJson {
    count: u64,
    floor_lovelace: Option<u64>,
    listings: Vec<crate::store::Listing>,
}

pub async fn listings(
    State(state): State<AppState>,
    Query(params): Query<ListingsParams>,
) -> Result<Response, ApiError> {
    let policy = params
        .policy
        .clone()
        .ok_or_else(|| ApiError::BadRequest("policy is required".into()))?;
    if policy.len() != 56 || !policy.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(ApiError::BadRequest("policy must be 56 hex chars".into()));
    }
    let venue = params.venue.clone();
    // Default to the hard cap so all of a policy's listings come back in one
    // page (per-policy counts sit well under it); no cursor pagination yet.
    let limit = params.limit.unwrap_or(state.max_limit).min(state.max_limit);

    let db = state.db.clone();
    let (rows, count) = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
        let conn = db.open_ro()?;
        query::fetch_listings(&conn, &policy, venue.as_deref(), limit)
    })
    .await
    .map_err(|e| ApiError::Internal(e.into()))??;

    if params.format.as_deref() == Some("json") {
        let floor = rows.iter().filter_map(|r| r.price_lovelace).min();
        return Ok(Json(ListingsJson {
            count,
            floor_lovelace: floor,
            listings: rows,
        })
        .into_response());
    }

    let page = encode::build_listings_page(rows, count)?;
    let bytes = market_ledger_wire::encode_listings_page(&page)
        .map_err(|e| ApiError::Internal(anyhow::anyhow!("wire encode failed: {e}")))?;
    Ok(([(header::CONTENT_TYPE, "application/octet-stream")], bytes).into_response())
}
