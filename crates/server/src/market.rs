//! Market-data sidebar backend: symbol catalog, MCX commodity list and the
//! `/ws` push channel.
//!
//! Quotes come only from the live Dhan session (REST snapshot + websocket
//! feed). The JSON shapes deliberately match the old app so the same UI
//! contract applies.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::response::IntoResponse;
use algo_core::model::Candle;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::{broadcast, Notify};

use crate::broker::DhanState;

/// Bucket size (seconds) of a chart timeframe for live bar patching.
pub fn tf_bucket_secs(tf: &str) -> i64 {
    match tf {
        "1min" => 60,
        "2min" => 120,
        "3min" => 180,
        "4min" => 240,
        "5min" => 300,
        "10min" => 600,
        "15min" => 900,
        "30min" => 1800,
        "1hour" => 3600,
        "4hour" => 14400,
        "1day" | "day" | "daily" => 86400,
        _ => 0,
    }
}

/// IST seconds-of-day at which the regular session opens. Pre-open auction
/// ticks must not seed or advance a candle.
pub const IST_SESSION_OPEN_SECS: i64 = 9 * 3600 + 15 * 60;

/// Whether a tick timestamped `now_ist` (epoch seconds whose clock value is IST)
/// belongs to the regular session.
pub fn ist_session_started(now_ist: i64) -> bool {
    now_ist.rem_euclid(86_400) >= IST_SESSION_OPEN_SECS
}

/// Indian session close (IST seconds-of-day, 23:30) covering both the cash/F&O
/// day and the MCX evening session.
pub const IST_SESSION_CLOSE_SECS: i64 = 23 * 3600 + 30 * 60;

/// Whether `now_ist` (epoch seconds whose clock value is IST) is a weekday.
/// Weekends are never a live session, so stored closes from the previous
/// trading day must not drive today's analysis.
pub fn ist_weekday(now_ist: i64) -> bool {
    let days = now_ist.div_euclid(86_400);
    let weekday = (days + 4).rem_euclid(7);
    weekday != 0 && weekday != 6
}

/// Whether the exchange is in its regular session (weekday, between the open
/// and the late MCX close). Used to gate analysis so a weekend / closed market
/// never evaluates on the last stored session's data.
pub fn market_session_open(now_ist: i64) -> bool {
    ist_weekday(now_ist)
        && ist_session_started(now_ist)
        && now_ist.rem_euclid(86_400) <= IST_SESSION_CLOSE_SECS
}

/// Convenience: whether the exchange session is open right now (IST).
pub fn session_open_now() -> bool {
    market_session_open(now_secs() + 19_800)
}

/// Bound on the number of tick-maintained candle series kept in memory.
const LIVE_BARS_CAP: usize = 2048;

/// Raw catalog extracted from the old app: `{symbols: [...], watchlists: {...}}`.
pub fn catalog_str() -> &'static str {
    include_str!("market.json")
}

pub fn catalog_json() -> Value {
    serde_json::from_str(catalog_str()).unwrap_or(Value::Null)
}

pub fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Wall-clock milliseconds since the Unix epoch. Used to stamp every quote write
/// so a consumer can measure how old a price is (the published quote itself only
/// carries the number, never when it arrived).
pub fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Segment-aware quote cache key: indices live under `IDX_I:<sid>` (unchanged),
/// every other segment lives under `<SEG>:<sid>` (e.g. `NSE_EQ:13`,
/// `NSE_FNO:111`) so two segments sharing a security id can never overwrite each
/// other. Bare `NSE`/`BSE` keep the old index mapping.
pub fn quote_key(sid: i64, exch: &str) -> String {
    match exch.to_uppercase().as_str() {
        "NSE" | "BSE" | "IDX_I" => format!("IDX_I:{}", sid),
        "" => sid.to_string(),
        other => format!("{}:{}", other, sid),
    }
}

/// Legacy quote key from the old plain-id scheme: indices under `IDX_I:<sid>`,
/// everything else as the bare security id. Prebuilt web clients (WASM chart /
/// option chain / sidebar JS) still look quotes up this way, so the server also
/// publishes every non-index quote under this alias alongside its primary key.
pub fn legacy_quote_key(sid: i64, exch: &str) -> String {
    match exch.to_uppercase().as_str() {
        "NSE" | "BSE" | "IDX_I" => format!("IDX_I:{}", sid),
        _ => sid.to_string(),
    }
}

/// Legacy alias for a primary key produced by [`quote_key`], or `None` when the
/// legacy key is identical to the primary key (`IDX_I:<sid>` indices and bare
/// ids). Derived from the key alone so every write chokepoint (quotes, container,
/// `/ws` broadcast) can mirror the legacy alias without needing the segment.
pub fn quote_alias(key: &str) -> Option<String> {
    if key.starts_with("IDX_I:") {
        return None;
    }
    let (_, sid) = key.rsplit_once(':')?;
    if sid.parse::<i64>().is_ok() {
        Some(sid.to_string())
    } else {
        None
    }
}

#[derive(Deserialize)]
struct RawCatalog {
    #[serde(default)]
    symbols: Vec<Value>,
    #[serde(default)]
    watchlists: HashMap<String, Vec<Value>>,
}

/// Live near-month MCX futures resolved from the Dhan scrip master.
///
/// There is deliberately **no static fallback**. The old bundled list used
/// made-up ids (`500001..500015`) that are not MCX contracts at all - several of
/// them are unrelated BSE equities and the rest do not exist - so subscribing or
/// backfilling them could never yield a quote. On a fresh install that list was
/// served during the scrip-master warm-up window, the sidebar cached it forever,
/// and the commodities section stayed stuck on `-` with no daily change. While
/// the master is warming this now returns an empty list (and the API flags it as
/// `warming`), so the UI waits for real contract ids instead of pinning fake
/// ones. Dhan rolls MCX contract ids every expiry, so only the master is
/// authoritative.
pub fn commodity_rows() -> Vec<crate::scrip::CommodityRow> {
    #[cfg(test)]
    if let Some(rows) = test_commodity_rows() {
        return rows;
    }
    crate::scrip::get()
        .map(|sc| sc.commodity_futures())
        .unwrap_or_default()
}

/// Test-only commodity fixture. Production always derives the list from the
/// scrip master (there is no static fallback any more), but scanner/resolver
/// tests need a deterministic MCX set because the master is a network download.
#[cfg(test)]
thread_local! {
    static TEST_COMMODITY_ROWS: std::cell::RefCell<Option<Vec<crate::scrip::CommodityRow>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn test_commodity_rows() -> Option<Vec<crate::scrip::CommodityRow>> {
    TEST_COMMODITY_ROWS.with(|c| c.borrow().clone())
}

/// Install the deterministic MCX fixture for this thread's tests.
#[cfg(test)]
pub fn set_test_commodity_rows(rows: Vec<crate::scrip::CommodityRow>) {
    TEST_COMMODITY_ROWS.with(|c| *c.borrow_mut() = Some(rows));
}

/// Clears the fixture. Tests get a guard instead of calling this directly so a
/// panic cannot leak the fixture onto a reused harness thread.
#[cfg(test)]
pub fn clear_test_commodity_rows() {
    TEST_COMMODITY_ROWS.with(|c| *c.borrow_mut() = None);
}

/// RAII install of [`test_commodity_fixture`] for the duration of a test.
#[cfg(test)]
pub struct CommodityFixtureGuard;

#[cfg(test)]
impl CommodityFixtureGuard {
    pub fn install() -> Self {
        set_test_commodity_rows(test_commodity_fixture());
        Self
    }
}

#[cfg(test)]
impl Drop for CommodityFixtureGuard {
    fn drop(&mut self) {
        clear_test_commodity_rows();
    }
}

/// The MCX fixture the scanner tests expect: GOLD/SILVER/CRUDEOIL/... with the
/// same option coverage the removed bundled list had, using ids that are still
/// clearly test-only. Kept in one place so every test shares it.
#[cfg(test)]
pub fn test_commodity_fixture() -> Vec<crate::scrip::CommodityRow> {
    let mk = |name: &str, sid: i64, lot: f64, has_options: bool| crate::scrip::CommodityRow {
        name: name.to_string(),
        trading_symbol: format!("{name}-TEST-FUT"),
        security_id: sid,
        lot,
        expiry: "2026-11-30".to_string(),
        has_options,
    };
    vec![
        mk("GOLD", 500001, 100.0, true),
        mk("SILVER", 500002, 30.0, true),
        mk("CRUDEOIL", 500003, 100.0, true),
        mk("NATURALGAS", 500004, 1250.0, true),
        mk("COPPER", 500005, 2500.0, true),
        mk("ZINC", 500006, 5000.0, true),
        mk("ALUMINIUM", 500007, 5000.0, true),
        mk("LEAD", 500008, 5000.0, true),
        mk("NICKEL", 500009, 1500.0, true),
        mk("SILVERM", 500010, 5.0, false),
        mk("GOLDM", 500011, 10.0, false),
    ]
}

pub fn commodities_json() -> Value {
    let list: Vec<Value> = commodity_rows()
        .into_iter()
        .map(|c| {
            json!({
                "name": c.name,
                "symbol": c.trading_symbol,
                "security_id": c.security_id,
                "lot_size": c.lot,
                "tick_size": 0.0,
                "expiry": c.expiry,
                "has_options": c.has_options,
            })
        })
        .collect();
    // `warming` tells the UI to keep retrying instead of caching an empty set:
    // the contract master is still downloading/parsing (or failed), so there are
    // no authoritative MCX ids yet. `failed` distinguishes a permanent miss
    // (blocked download) from the normal warm-up window so the UI can say so.
    let status = crate::scrip::warm_status();
    json!({
        "commodities": list,
        "warming": status == "loading",
        "failed": status == "failed",
    })
}

/// `Some(false)` when the security is a known MCX commodity with no listed
/// options (futures-only), `None` when unknown so callers keep the default.
///
/// Never returns `Some(false)` for a non-commodity id (index/stock), because the
/// option-chain and target paths call this for every underlying.
pub fn commodity_has_options(sid: i64) -> Option<bool> {
    commodity_rows()
        .into_iter()
        .find(|c| c.security_id == sid)
        .map(|c| c.has_options)
}

/// Whether `sid` is a **live, tradeable MCX contract** in the authoritative
/// scrip master.
///
/// Unlike [`commodity_has_options`] this is strict: once the master is `ready`,
/// any id that is not one of the current MCX near-month futures is `Some(false)`.
/// It exists to purge stale saved commodity lists (the old bundled fallback ids
/// `500001..500015` were never real MCX contracts, and rolled/expired contract
/// ids stop being tradeable), without making the option-chain lookup reject
/// index/stock ids. Returns `None` while the master is warming so callers keep
/// whatever they had.
pub fn commodity_is_live_contract(sid: i64) -> Option<bool> {
    if commodity_rows().iter().any(|c| c.security_id == sid) {
        return Some(true);
    }
    match crate::scrip::warm_status() {
        "ready" => Some(false),
        _ => None,
    }
}

/// Basket of the most liquid F&O underlyings: every stock that is a member of
/// the NIFTY 50, BANK NIFTY, SENSEX, FINNIFTY or MIDCAP NIFTY index. These are
/// the names whose stock options actually carry volume and a tight spread, so
/// the "Liquid F&O" scanner ranks this basket instead of the whole equity list.
/// Ids come from the shipped watchlists; a missing name simply does not appear.
pub fn liquid_stocks() -> Vec<(i64, String, String)> {
    let cat: RawCatalog = match serde_json::from_str(catalog_str()) {
        Ok(c) => c,
        Err(_) => return Vec::new(),
    };
    let mut out: Vec<(i64, String, String)> = Vec::new();
    let mut seen: std::collections::HashSet<i64> = std::collections::HashSet::new();
    for key in [
        "NIFTY 50 COMPANIES",
        "BANK NIFTY COMPANIES",
        "SENSEX COMPANIES",
        "FINNIFTY COMPANIES",
        "MIDCAP NIFTY COMPANIES",
    ] {
        let Some(items) = cat.watchlists.get(key) else { continue };
        for row in items {
            let Some(arr) = row.as_array() else { continue };
            let sid = arr.get(1).and_then(|v| v.as_i64()).unwrap_or(0);
            let name = arr.get(0).and_then(|v| v.as_str()).unwrap_or("").to_string();
            if sid > 0 && !name.is_empty() && seen.insert(sid) {
                out.push((sid, name, "NSE_EQ".to_string()));
            }
        }
    }
    out
}

/// Equity-preferring lookup: some security ids are shared by an index and a
/// stock in the shipped catalog (e.g. `25` is both BANK NIFTY on `IDX_I` and
/// ADANIENT on `NSE_EQ`). `symbol_meta` returns whichever row comes first, which
/// would resolve an ADANIENT liquid pick as a BANK NIFTY option. Scanners that
/// only ever pick stocks use this to force the `NSE_EQ` row; anything else falls
/// back to the normal lookup.
pub fn equity_meta(sid: i64) -> Option<(String, String, String)> {
    if sid <= 0 {
        return None;
    }
    let cat: RawCatalog = serde_json::from_str(catalog_str()).ok()?;
    for row in &cat.symbols {
        if let Some(arr) = row.as_array() {
            if arr.get(1).and_then(|v| v.as_i64()) == Some(sid)
                && arr.get(2).and_then(|v| v.as_str()) == Some("NSE_EQ")
            {
                let name = arr.get(0).and_then(|v| v.as_str()).unwrap_or("").to_string();
                let seg = arr.get(2).and_then(|v| v.as_str()).unwrap_or("NSE_EQ").to_string();
                let inst = arr.get(3).and_then(|v| v.as_str()).unwrap_or("EQ").to_string();
                return Some((name, seg, inst));
            }
        }
    }
    symbol_meta(sid)
}

/// Every security the live feed subscribes to: the dropdown symbols, the
/// market-watch companies and the MCX commodities.
pub fn securities() -> Vec<(i64, String)> {
    let cat: RawCatalog = match serde_json::from_str(catalog_str()) {
        Ok(c) => c,
        Err(_) => return Vec::new(),
    };
    let mut out: Vec<(i64, String)> = Vec::new();
    let mut seen: std::collections::HashSet<i64> = std::collections::HashSet::new();
    let push = |sid: i64, exch: &str, out: &mut Vec<(i64, String)>, seen: &mut std::collections::HashSet<i64>| {
        if sid <= 0 || !seen.insert(sid) {
            return;
        }
        out.push((sid, exch.to_string()));
    };
    for row in &cat.symbols {
        if let Some(arr) = row.as_array() {
            let sid = arr.get(1).and_then(|v| v.as_i64()).unwrap_or(0);
            let exch = arr.get(2).and_then(|v| v.as_str()).unwrap_or("NSE_EQ");
            push(sid, exch, &mut out, &mut seen);
        }
    }
    for items in cat.watchlists.values() {
        for row in items {
            if let Some(arr) = row.as_array() {
                let sid = arr.get(1).and_then(|v| v.as_i64()).unwrap_or(0);
                push(sid, "NSE_EQ", &mut out, &mut seen);
            }
        }
    }
    for c in commodity_rows() {
        push(c.security_id, "MCX_COMM", &mut out, &mut seen);
    }
    out
}

/// `(name, exchange_segment, instrument)` for a security id in the catalog,
/// watchlists or the MCX commodity set. Used by the realtime scanners to build
/// tradeable instruments (option resolution needs the underlying name).
pub fn symbol_meta(sid: i64) -> Option<(String, String, String)> {
    if sid <= 0 {
        return None;
    }
    let cat: RawCatalog = serde_json::from_str(catalog_str()).ok()?;
    for row in &cat.symbols {
        if let Some(arr) = row.as_array() {
            if arr.get(1).and_then(|v| v.as_i64()) == Some(sid) {
                let name = arr.get(0).and_then(|v| v.as_str()).unwrap_or("").to_string();
                let seg = arr.get(2).and_then(|v| v.as_str()).unwrap_or("NSE_EQ").to_string();
                let inst = arr.get(3).and_then(|v| v.as_str()).unwrap_or("EQ").to_string();
                return Some((name, seg, inst));
            }
        }
    }
    for items in cat.watchlists.values() {
        for row in items {
            if let Some(arr) = row.as_array() {
                if arr.get(1).and_then(|v| v.as_i64()) == Some(sid) {
                    let name = arr.get(0).and_then(|v| v.as_str()).unwrap_or("").to_string();
                    return Some((name, "NSE_EQ".to_string(), "EQ".to_string()));
                }
            }
        }
    }
    for c in commodity_rows() {
        if c.security_id == sid {
            return Some((c.name, "MCX_COMM".to_string(), "FUTCOM".to_string()));
        }
    }
    None
}

/// Gate for the upstream REST snapshot: at most one Dhan round-trip in flight,
/// with a minimum gap between them. Fast client polls otherwise pile up calls
/// and trip Dhan's rate limit.
#[derive(Default)]
struct RestGate {
    busy: bool,
    last: Option<Instant>,
}

#[derive(Clone)]
pub struct MarketState {
    pub quotes: Arc<Mutex<HashMap<String, Value>>>,
    pub bc: broadcast::Sender<String>,
    /// Live container: every tick from the shared websocket connection lands
    /// here the instant it is applied, keyed by quote key. Running trades read
    /// their own leg from this shared container instead of refetching.
    pub container: Arc<Mutex<HashMap<String, Value>>>,
    /// Bounds the upstream Dhan REST snapshot traffic.
    rest_gate: Arc<Mutex<RestGate>>,
    /// Tick-native candle series per `{exchange}:{security_id}:{timeframe}`,
    /// seeded once from REST and then advanced by websocket ticks.
    live_bars: Arc<Mutex<HashMap<String, LiveBars>>>,
    /// Reverse index `"{exchange}:{security_id}" -> [bar keys]` so a tick only
    /// touches the series tracking that exact pair.
    bar_index: Arc<Mutex<HashMap<String, Vec<String>>>>,
    /// Woken on every applied tick so the position guardian can react to the
    /// freshest price instead of waiting for its polling interval.
    tick_notify: Arc<Notify>,
    /// Keys whose published quote is owned by a dedicated corrector. Dhan's live
    /// feed is stale for the GIFT NIFTY index, so normal writers must not clobber
    /// the candle-derived value supplied by the corrector (see `lock_key`).
    locked_keys: Arc<Mutex<HashSet<String>>>,
    /// Per-quote running LTP high-water. The published `quotes` map only ever
    /// holds the LATEST print, so a position guardian that wakes on coalesced
    /// ticks reads the latest value and never sees a brief intra-tick spike that
    /// already got overwritten - which under-recorded the profit peak and made a
    /// give-back trail cut far below the real high. This map ratchets the true
    /// high at the exact moment every quote is written (the single write
    /// chokepoint, `set_quote_owned`) so the peak can never be missed. It is a
    /// separate map so the published quote payload and UI are unchanged.
    high_water: Arc<Mutex<HashMap<String, f64>>>,
    /// Wall-clock (ms) of the last LTP-bearing write per quote key. The published
    /// quote only carries a price, not when it arrived, so the exit guardian
    /// cannot tell a live price from one frozen by a dead feed. This map records
    /// the write instant at the single write chokepoint (`set_quote_owned`) so a
    /// missing/stale exit LTP is detected BEFORE it books a wrong SL/target.
    quote_at: Arc<Mutex<HashMap<String, i64>>>,
    /// Keys whose current quote state was touched by an actual websocket tick
    /// (Ticker / Quote / Full / PrevClose / OI packets). REST seeding never
    /// enters this set, so analysis can tell a live tick from a stored row.
    tick_prov: Arc<Mutex<HashSet<String>>>,
    /// IST timestamp (secs) at which each authoritative previous close was
    /// written. A close seeded before the 09:15 session open, or carried over
    /// from a previous IST day, is stale and is rejected by `prev_close_of`.
    prev_close_at: Arc<Mutex<HashMap<String, i64>>>,
    /// Timeframes each `(exchange, security_id)` owner wants a live series for.
    /// A tick for an owner with no seeded series yet bootstraps one of these
    /// series on the spot, so a slow/failed REST seed can never leave the
    /// engine without candles while live ticks are streaming.
    wanted_tfs: Arc<Mutex<HashMap<String, Vec<String>>>>,
    /// Owners pinned against the `LIVE_BARS_CAP` eviction (open position legs
    /// and their seeded series), so a hot series cannot be evicted mid-trade.
    pinned_bars: Arc<Mutex<HashSet<String>>>,
    /// Bounded seed-failure bookkeeping per series key: attempts and the
    /// earliest instant the background pump may retry. A no-data (illiquid)
    /// series is parked for the session so the scanner stops re-requesting it.
    seed_fails: Arc<Mutex<HashMap<String, SeedFail>>>,
    /// Series keys that Dhan answered with zero candles (illiquid contract).
    /// Kept out of the seed queue for the day and surfaced as "no data".
    seed_nodata: Arc<Mutex<HashSet<String>>>,
    /// Monotonic bump whenever a seeded series changes (load/seed/tick), so the
    /// persistence snapshot only rewrites when something actually changed.
    bars_epoch: Arc<AtomicU64>,
}

/// Retry/backoff state for one failed candle seed.
#[derive(Clone, Copy, Debug)]
struct SeedFail {
    attempts: u32,
    retry_at: Instant,
}

/// One persisted candle series row (`data/candle_seeds.json`).
#[derive(Clone, Serialize, Deserialize)]
pub struct PersistedSeries {
    pub sec_id: i64,
    pub exch: String,
    pub tf: String,
    pub candles: Vec<Candle>,
}

/// A live, tick-maintained candle series.
struct LiveBars {
    candles: Vec<Candle>,
    updated: Instant,
    /// Set once a websocket tick has actually advanced this series. A series
    /// that only carries a REST seed is history/bootstrap, never a live series
    /// the analysis may trade on.
    live: bool,
    /// When the series was last seeded from REST. Used to gate repeat seeds so
    /// a series waiting for its first tick is not re-fetched every scan pass.
    seeded_at: Option<Instant>,
}

/// Series key for the live candle store: the exchange segment is part of the
/// key because a Dhan security id is not unique across segments.
fn bar_series_key(sec_id: i64, exch: &str, tf: &str) -> String {
    format!("{}:{}:{}", exch.to_uppercase(), sec_id, tf)
}

/// Owner key for the reverse tick index: one exact `(segment, security_id)`.
fn bar_owner_key(sec_id: i64, exch: &str) -> String {
    format!("{}:{}", exch.to_uppercase(), sec_id)
}

impl MarketState {
    pub fn new() -> Self {
        // Deep enough that a slow client / tick burst does not silently drop
        // quote frames. Even if a client still lags past this ring, `ws_loop`
        // resyncs it with a full snapshot.
        let (bc, _) = broadcast::channel(1024);
        MarketState {
            quotes: Arc::new(Mutex::new(HashMap::new())),
            container: Arc::new(Mutex::new(HashMap::new())),
            bc,
            rest_gate: Arc::new(Mutex::new(RestGate::default())),
            live_bars: Arc::new(Mutex::new(HashMap::new())),
            bar_index: Arc::new(Mutex::new(HashMap::new())),
            tick_notify: Arc::new(Notify::new()),
            locked_keys: Arc::new(Mutex::new(HashSet::new())),
            high_water: Arc::new(Mutex::new(HashMap::new())),
            quote_at: Arc::new(Mutex::new(HashMap::new())),
            tick_prov: Arc::new(Mutex::new(HashSet::new())),
            prev_close_at: Arc::new(Mutex::new(HashMap::new())),
            wanted_tfs: Arc::new(Mutex::new(HashMap::new())),
            pinned_bars: Arc::new(Mutex::new(HashSet::new())),
            seed_fails: Arc::new(Mutex::new(HashMap::new())),
            seed_nodata: Arc::new(Mutex::new(HashSet::new())),
            bars_epoch: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Remember that `(exch, sec_id)` wants a live series for `tf`. Called when
    /// a scan/seed asks for the series so a tick can bootstrap it even before
    /// the REST seed lands.
    pub fn want_bars(&self, sec_id: i64, exch: &str, tf: &str) {
        if sec_id <= 0 || tf.is_empty() {
            return;
        }
        let owner = bar_owner_key(sec_id, exch);
        if let Ok(mut g) = self.wanted_tfs.lock() {
            let list = g.entry(owner).or_default();
            if !list.iter().any(|t| t == tf) {
                if list.len() >= 8 {
                    list.remove(0);
                }
                list.push(tf.to_string());
            }
        }
    }

    /// Pin the series of this owner so capacity eviction never drops it while a
    /// position or entry is live on it.
    pub fn pin_series(&self, sec_id: i64, exch: &str) {
        if sec_id <= 0 {
            return;
        }
        if let Ok(mut g) = self.pinned_bars.lock() {
            g.insert(bar_owner_key(sec_id, exch));
        }
    }

    /// Replace the whole pin set with the given open legs (used on position
    /// book changes so closed legs stop being protected).
    pub fn set_pinned_series(&self, legs: &[(i64, String)]) {
        let mut next = HashSet::new();
        for (sid, exch) in legs {
            if *sid > 0 && !exch.is_empty() {
                next.insert(bar_owner_key(*sid, exch));
            }
        }
        if let Ok(mut g) = self.pinned_bars.lock() {
            *g = next;
        }
    }

    /// Remove a pin once the position is closed and the series can age out.
    pub fn unpin_series(&self, sec_id: i64, exch: &str) {
        if let Ok(mut g) = self.pinned_bars.lock() {
            g.remove(&bar_owner_key(sec_id, exch));
        }
    }

    /// Whether the seed pump may attempt this series now (no failure yet, or
    /// its exponential backoff has elapsed).
    pub fn seed_retry_ready(&self, sec_id: i64, exch: &str, tf: &str) -> bool {
        let key = bar_series_key(sec_id, exch, tf);
        if self
            .seed_nodata
            .lock()
            .map(|g| g.contains(&key))
            .unwrap_or(false)
        {
            return false;
        }
        self.seed_fails
            .lock()
            .ok()
            .and_then(|g| g.get(&key).map(|f| Instant::now() >= f.retry_at))
            .unwrap_or(true)
    }

    /// Whether Dhan returned zero candles for this series (illiquid contract):
    /// the engine treats it as "no data" instead of a warming series.
    pub fn bars_no_data(&self, sec_id: i64, exch: &str, tf: &str) -> bool {
        let key = bar_series_key(sec_id, exch, tf);
        self.seed_nodata
            .lock()
            .map(|g| g.contains(&key))
            .unwrap_or(false)
    }

    /// Record a failed candle fetch. Empty data parks the series as no-data for
    /// the session; other errors back off exponentially (5s -> 120s cap).
    pub fn note_seed_failure(&self, sec_id: i64, exch: &str, tf: &str, no_data: bool) {
        if sec_id <= 0 || tf.is_empty() {
            return;
        }
        let key = bar_series_key(sec_id, exch, tf);
        if no_data {
            if let Ok(mut g) = self.seed_nodata.lock() {
                g.insert(key);
            }
            return;
        }
        if let Ok(mut g) = self.seed_fails.lock() {
            let attempts = g.get(&key).map(|f| f.attempts).unwrap_or(0) + 1;
            let secs = (5u64 << (attempts.saturating_sub(1)).min(5)).min(120);
            g.insert(
                key,
                SeedFail {
                    attempts,
                    retry_at: Instant::now() + Duration::from_secs(secs),
                },
            );
        }
    }

    /// Sleep until the current backoff for this series elapses (bounded). Used
    /// by the seed pump to retry a failed seed on its own.
    pub async fn seed_retry_wait(&self, sec_id: i64, exch: &str, tf: &str) {
        let key = bar_series_key(sec_id, exch, tf);
        let mut wait = Duration::from_millis(500);
        if let Ok(g) = self.seed_fails.lock() {
            if let Some(f) = g.get(&key) {
                let now = Instant::now();
                if f.retry_at > now {
                    wait = (f.retry_at - now).min(Duration::from_secs(60));
                } else {
                    wait = Duration::from_millis(50);
                }
            }
        }
        tokio::time::sleep(wait).await;
    }

    /// Clear failure/no-data state after a successful seed.
    pub fn clear_seed_failure(&self, sec_id: i64, exch: &str, tf: &str) {
        let key = bar_series_key(sec_id, exch, tf);
        if let Ok(mut g) = self.seed_fails.lock() {
            g.remove(&key);
        }
        if let Ok(mut g) = self.seed_nodata.lock() {
            g.remove(&key);
        }
    }

    /// Current bars epoch (bumped on every seed/tick write).
    pub fn bars_epoch(&self) -> u64 {
        self.bars_epoch.load(Ordering::Relaxed)
    }

    /// Snapshot the seeded series for disk persistence, capped to the newest
    /// 600 candles per series so the file stays small. Series with no seed are
    /// skipped.
    pub fn snapshot_seeded(&self) -> Vec<PersistedSeries> {
        let Ok(bars) = self.live_bars.lock() else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for (key, lb) in bars.iter() {
            if lb.seeded_at.is_none() || lb.candles.is_empty() {
                continue;
            }
            let mut parts = key.rsplitn(3, ':');
            let tf = parts.next().unwrap_or("").to_string();
            let sid = parts.next().and_then(|s| s.parse::<i64>().ok()).unwrap_or(0);
            let exch = parts.next().unwrap_or("").to_string();
            if sid <= 0 || tf.is_empty() || exch.is_empty() {
                continue;
            }
            let start = lb.candles.len().saturating_sub(600);
            out.push(PersistedSeries {
                sec_id: sid,
                exch,
                tf,
                candles: lb.candles[start..].to_vec(),
            });
        }
        out
    }

    /// Load persisted candle series back into the tick store after a restart,
    /// so warm series survive a reboot without waiting for a fresh REST seed.
    /// Existing in-memory series are never overwritten.
    pub fn load_seeded(&self, rows: &[PersistedSeries]) -> usize {
        let mut n = 0usize;
        for r in rows {
            if r.sec_id <= 0 || r.candles.len() < 3 {
                continue;
            }
            if self.bars_seeded(r.sec_id, &r.exch, &r.tf) {
                continue;
            }
            self.seed_bars(r.sec_id, &r.exch, &r.tf, r.candles.clone());
            n += 1;
        }
        n
    }

    /// Seed (or refresh) a live candle series from a one-time REST fetch. After
    /// this the series is advanced by websocket ticks.
    pub fn seed_bars(&self, sec_id: i64, exch: &str, tf: &str, candles: Vec<Candle>) {
        if sec_id <= 0 || candles.is_empty() {
            return;
        }
        let key = bar_series_key(sec_id, exch, tf);
        let owner = bar_owner_key(sec_id, exch);
        let evict: Option<String> = {
            let Ok(bars) = self.live_bars.lock() else { return };
            if bars.len() >= LIVE_BARS_CAP && !bars.contains_key(&key) {
                let pinned = self
                    .pinned_bars
                    .lock()
                    .map(|p| p.clone())
                    .unwrap_or_default();
                let owner_of = |k: &String| -> String {
                    let mut it = k.rsplitn(3, ':');
                    let _tf = it.next();
                    let sid = it.next().unwrap_or("");
                    let ex = it.next().unwrap_or("");
                    format!("{}:{}", ex, sid)
                };
                bars.iter()
                    .filter(|(k, _)| !pinned.contains(&owner_of(k)))
                    .min_by_key(|(_, b)| b.updated)
                    .map(|(k, _)| k.clone())
            } else {
                None
            }
        };
        if let Some(old) = evict {
            if let Some((owner_old, _)) = old.rsplit_once(':') {
                if let Ok(mut idx) = self.bar_index.lock() {
                    if let Some(list) = idx.get_mut(owner_old) {
                        list.retain(|k| k != &old);
                        if list.is_empty() {
                            idx.remove(owner_old);
                        }
                    }
                }
            }
            if let Ok(mut bars) = self.live_bars.lock() {
                bars.remove(&old);
            }
        }
        if let Ok(mut bars) = self.live_bars.lock() {
            let keep_live = bars.get(&key).map(|b| b.live).unwrap_or(false);
            let pinned = self
                .pinned_bars
                .lock()
                .map(|p| p.contains(&owner))
                .unwrap_or(false);
            bars.insert(
                key.clone(),
                LiveBars {
                    candles,
                    updated: Instant::now(),
                    live: keep_live || pinned,
                    seeded_at: Some(Instant::now()),
                },
            );
        }
        if let Ok(mut idx) = self.bar_index.lock() {
            let list = idx.entry(owner).or_default();
            if !list.contains(&key) {
                list.push(key);
            }
        }
        self.bars_epoch.fetch_add(1, Ordering::Relaxed);
    }

    /// Live series for `(sec_id, exch, tf)` built from REST seed + websocket
    /// ticks. A REST-seeded series (at least 3 candles) is ready to serve: the
    /// seed is real market history and the ready state must not hard-depend on
    /// a websocket tick ever arriving (ticks are optional updates after the
    /// seed). Live-quote safety comes from the fresh-quote gate, not here.
    /// A series bootstrapped purely from ticks (no REST seed) is served once it
    /// holds at least 3 bars.
    pub fn live_bars_for(&self, sec_id: i64, exch: &str, tf: &str) -> Option<Vec<Candle>> {
        let key = bar_series_key(sec_id, exch, tf);
        let bars = self.live_bars.lock().ok()?;
        let lb = bars.get(&key)?;
        if lb.candles.len() >= 3 && (lb.seeded_at.is_some() || lb.live) {
            Some(lb.candles.clone())
        } else {
            None
        }
    }

    /// Whether this series has been seeded from REST so a background seed does
    /// not need to be re-queued. A tick-bootstrapped series is not "seeded".
    pub fn bars_seeded(&self, sec_id: i64, exch: &str, tf: &str) -> bool {
        let key = bar_series_key(sec_id, exch, tf);
        self.live_bars
            .lock()
            .ok()
            .and_then(|b| b.get(&key).map(|lb| lb.seeded_at.is_some()))
            .unwrap_or(false)
    }

    /// Whether a websocket tick has advanced this series (it is live).
    pub fn bars_live(&self, sec_id: i64, exch: &str, tf: &str) -> bool {
        let key = bar_series_key(sec_id, exch, tf);
        self.live_bars
            .lock()
            .ok()
            .and_then(|b| b.get(&key).map(|lb| lb.live))
            .unwrap_or(false)
    }

    /// Advance every live series tracking `sec_id` with a fresh trade price.
    /// `now_ist` is the IST wall-clock second the candle timestamps use.
    ///
    /// A seeded series is updated (same bucket = update the bar, newer bucket =
    /// open a new bar, older bucket e.g. a bar-end/clock-offset tick = still
    /// update the last bar instead of silently dropping it). When no series
    /// exists yet for a wanted timeframe the tick bootstraps one from the trade
    /// price, so a failed/slow REST seed can never deadlock the series.
    pub fn patch_tick(&self, sec_id: i64, exch: &str, price: f64, now_ist: i64) {
        if sec_id <= 0 || price <= 0.0 {
            return;
        }
        if !ist_session_started(now_ist) {
            return;
        }
        let owner = bar_owner_key(sec_id, exch);
        let keys = match self.bar_index.lock() {
            Ok(idx) => match idx.get(&owner) {
                Some(k) if !k.is_empty() => k.clone(),
                _ => Vec::new(),
            },
            Err(_) => return,
        };
        let mut created: Vec<String> = Vec::new();
        if keys.is_empty() {
            // No series yet: bootstrap from the tick for every wanted tf.
            let wanted = self
                .wanted_tfs
                .lock()
                .map(|g| g.get(&owner).cloned().unwrap_or_default())
                .unwrap_or_default();
            if wanted.is_empty() {
                self.tick_notify.notify_waiters();
                return;
            }
            if let Ok(mut bars) = self.live_bars.lock() {
                for tf in wanted {
                    let step = tf_bucket_secs(&tf);
                    if step <= 0 {
                        continue;
                    }
                    let key = bar_series_key(sec_id, exch, &tf);
                    let bucket = now_ist - now_ist.rem_euclid(step);
                    match bars.get_mut(&key) {
                        Some(lb) => {
                            match lb.candles.last_mut() {
                                Some(last) if last.time == bucket => {
                                    last.close = price;
                                    if price > last.high {
                                        last.high = price;
                                    }
                                    if price < last.low {
                                        last.low = price;
                                    }
                                }
                                Some(last) if bucket > last.time => {
                                    lb.candles.push(Candle {
                                        time: bucket,
                                        open: price,
                                        high: price,
                                        low: price,
                                        close: price,
                                        volume: 0.0,
                                    });
                                }
                                Some(last) => {
                                    last.close = price;
                                    if price > last.high {
                                        last.high = price;
                                    }
                                    if price < last.low {
                                        last.low = price;
                                    }
                                }
                                None => {
                                    lb.candles.push(Candle {
                                        time: bucket,
                                        open: price,
                                        high: price,
                                        low: price,
                                        close: price,
                                        volume: 0.0,
                                    });
                                }
                            }
                            lb.live = true;
                            lb.updated = Instant::now();
                        }
                        None => {
                            bars.insert(
                                key.clone(),
                                LiveBars {
                                    candles: vec![Candle {
                                        time: bucket,
                                        open: price,
                                        high: price,
                                        low: price,
                                        close: price,
                                        volume: 0.0,
                                    }],
                                    updated: Instant::now(),
                                    live: true,
                                    seeded_at: None,
                                },
                            );
                            created.push(key);
                        }
                    }
                }
            }
            if !created.is_empty() {
                if let Ok(mut idx) = self.bar_index.lock() {
                    let list = idx.entry(owner).or_default();
                    for k in created {
                        if !list.contains(&k) {
                            list.push(k);
                        }
                    }
                }
            }
            self.bars_epoch.fetch_add(1, Ordering::Relaxed);
            self.tick_notify.notify_waiters();
            return;
        }
        if let Ok(mut bars) = self.live_bars.lock() {
            for key in keys {
                let tf = key.rsplit(':').next().unwrap_or("");
                let step = tf_bucket_secs(tf);
                if step <= 0 {
                    continue;
                }
                let Some(lb) = bars.get_mut(&key) else { continue };
                let bucket = now_ist - now_ist.rem_euclid(step);
                match lb.candles.last_mut() {
                    Some(last) if last.time == bucket => {
                        last.close = price;
                        if price > last.high {
                            last.high = price;
                        }
                        if price < last.low {
                            last.low = price;
                        }
                        lb.live = true;
                    }
                    Some(last) if bucket > last.time => {
                        lb.candles.push(Candle {
                            time: bucket,
                            open: price,
                            high: price,
                            low: price,
                            close: price,
                            volume: 0.0,
                        });
                        if lb.candles.len() > 5000 {
                            let n = lb.candles.len();
                            lb.candles.drain(0..n - 5000);
                        }
                        lb.live = true;
                    }
                    Some(last) => {
                        // Bucket older than the last bar (bar-end / clock skew):
                        // still update the newest bar instead of dropping the
                        // tick silently.
                        last.close = price;
                        if price > last.high {
                            last.high = price;
                        }
                        if price < last.low {
                            last.low = price;
                        }
                        lb.live = true;
                    }
                    None => {}
                }
                lb.updated = Instant::now();
            }
        }
        self.bars_epoch.fetch_add(1, Ordering::Relaxed);
        self.tick_notify.notify_waiters();
    }

    /// Handle to await on for the next applied market tick.
    pub fn tick_notify(&self) -> Arc<Notify> {
        self.tick_notify.clone()
    }

    /// Claim the right to start one upstream snapshot. `false` while a fetch is
    /// already in flight or before `min` has elapsed since the last one.
    pub fn try_rest(&self, min: Duration) -> bool {
        let Ok(mut g) = self.rest_gate.lock() else {
            return false;
        };
        if g.busy {
            return false;
        }
        if let Some(t) = g.last {
            if t.elapsed() < min {
                return false;
            }
        }
        g.busy = true;
        true
    }

    /// Release the gate and record completion time.
    pub fn rest_finished(&self) {
        if let Ok(mut g) = self.rest_gate.lock() {
            g.busy = false;
            g.last = Some(Instant::now());
        }
    }

    /// Take ownership of `key`. After this, `set_quote` ignores writes for it so
    /// a stale upstream tick/REST snapshot cannot overwrite the corrected value;
    /// only `set_quote_owned` publishes. Used for GIFT NIFTY, whose Dhan live
    /// feed is frozen while its candle series is correct.
    pub fn lock_key(&self, key: &str) {
        if let Ok(mut g) = self.locked_keys.lock() {
            g.insert(key.to_string());
        }
    }

    fn is_locked(&self, key: &str) -> bool {
        self.locked_keys
            .lock()
            .map(|g| g.contains(key))
            .unwrap_or(false)
    }

    /// The single canonical quote-record writer.
    ///
    /// Enforces the record invariants in one place:
    ///  - `close` is the authoritative previous close (incoming when > 0, else
    ///    the last authoritative value already in the record). It is NEVER
    ///    inferred from the LTP.
    ///  - `change` / `change_pct` are always `ltp - close` (0 when either side
    ///    is unknown) so no caller can publish a stored mismatch.
    ///  - `prev_ltp` carries the previous print for UI tick-direction only.
    pub fn set_quote(&self, key: String, value: Value) {
        if self.is_locked(&key) {
            return;
        }
        self.set_quote_owned(key, value);
    }

    /// Like `set_quote` but bypasses the owned-key guard. Only a corrector that
    /// has `lock_key`-ed the key should call this.
    pub fn set_quote_owned(&self, key: String, value: Value) {
        let Ok(mut g) = self.quotes.lock() else { return };
        let mut value = value;
        let mut last_ltp = 0.0;

        if let Some(ltp) = value.get("ltp").and_then(|v| v.as_f64()) {
            if ltp > 0.0 {
                last_ltp = ltp;
                let prev = g
                    .get(&key)
                    .and_then(|e| e.get("ltp"))
                    .and_then(|v| v.as_f64())
                    .unwrap_or(0.0);
                if prev > 0.0 && prev != ltp {
                    if let Some(obj) = value.as_object_mut() {
                        obj.insert("prev_ltp".to_string(), json!(prev));
                    }
                }
            }
        }

        // Authoritative previous close: a fresh incoming value wins; otherwise
        // reuse the stored close only while it is still valid for today's live
        // session (`prev_close_of` rejects a stale close from an earlier day or
        // a pre-09:15 seed). Never fabricate a close from the LTP.
        let incoming_close = value
            .get("close")
            .and_then(|v| v.as_f64())
            .filter(|c| *c > 0.0);
        if incoming_close.is_some() {
            if let Ok(mut m) = self.prev_close_at.lock() {
                m.insert(key.clone(), self.tick_clock_ist());
            }
        }
        let today_ist = self.tick_clock_ist().div_euclid(86_400);
        let stored_close = self
            .prev_close_at
            .lock()
            .ok()
            .and_then(|m| m.get(&key).copied())
            .filter(|at| at.div_euclid(86_400) == today_ist)
            .and_then(|_| {
                g.get(&key)
                    .and_then(|e| e.get("close"))
                    .and_then(|c| c.as_f64())
                    .filter(|c| *c > 0.0)
            });
        let prev_close = match incoming_close {
            Some(c) => Some(c),
            None => stored_close,
        };
        let close = prev_close.unwrap_or(0.0);
        let (change, pct) = if close > 0.0 && last_ltp > 0.0 {
            let chg = last_ltp - close;
            (chg, chg / close * 100.0)
        } else {
            (0.0, 0.0)
        };
        if let Some(obj) = value.as_object_mut() {
            obj.insert("close".to_string(), json!((close * 100.0).round() / 100.0));
            obj.insert("change".to_string(), json!((change * 100.0).round() / 100.0));
            obj.insert(
                "change_pct".to_string(),
                json!((pct * 100.0).round() / 100.0),
            );
        }

        // Cumulative session analytics (volume / OI / greeks) are not a live
        // touch: keep the stored values when an incoming LTP-only packet omits
        // them.
        if let Some(prev) = g.get(&key) {
            if let (Some(dst), Some(src)) = (value.as_object_mut(), prev.as_object()) {
                for field in ["volume", "oi", "chg_oi", "iv", "delta", "vega", "theta", "gamma"] {
                    if !dst.contains_key(field) {
                        if let Some(v) = src.get(field) {
                            dst.insert(field.to_string(), v.clone());
                        }
                    }
                }
            }
        }
        let alias = quote_alias(&key);
        g.insert(key.clone(), value.clone());
        if let Some(a) = &alias {
            g.insert(a.clone(), value);
        }
        let stored = g.get(&key).cloned();
        drop(g);
        if let Some(v) = stored {
            self.container_put(key.clone(), v);
        }
        // Ratchet the high-water at the write point (the ONLY place the latest
        // LTP is captured). A guardian that wakes on coalesced ticks then reads
        // this map and sees the true spike instead of only the surviving print.
        if last_ltp > 0.0 {
            if let Ok(mut m) = self.quote_at.lock() {
                m.insert(key.clone(), now_millis());
            }
            self.raise_high(&key, last_ltp);
        }
    }

    /// IST clock (epoch secs) stamped on prev-close / tick writes.
    fn tick_clock_ist(&self) -> i64 {
        now_secs() + 19_800
    }

    /// Authoritative previous close currently stored in the record, if any.
    /// A close recorded on a previous IST day is stale (yesterday's session
    /// close is not today's reference) and is rejected; only a same-day close
    /// may drive today's change / change_pct.
    pub fn prev_close_of(&self, key: &str) -> Option<f64> {
        let now_ist = self.tick_clock_ist();
        let stored_at = self
            .prev_close_at
            .lock()
            .ok()
            .and_then(|m| m.get(key).copied())?;
        if stored_at.div_euclid(86_400) != now_ist.div_euclid(86_400) {
            return None;
        }
        self.quotes
            .lock()
            .ok()
            .and_then(|g| {
                g.get(key)
                    .and_then(|v| v.get("close"))
                    .and_then(|c| c.as_f64())
            })
            .filter(|c| *c > 0.0)
    }

    /// Record an authoritative previous close (e.g. a feed `PrevClose` packet)
    /// without touching the live LTP or book. Recomputes change / change_pct
    /// from the stored LTP when one exists; creates a close-only record when
    /// the instrument has not ticked yet so the first tick can use it.
    pub fn set_prev_close(&self, key: &str, close: f64) {
        self.set_prev_close_at(key, close, now_secs() + 19_800);
    }

    /// Record a previous close stamped with an explicit IST clock. Test seam for
    /// the same-day staleness rule in `prev_close_of`.
    fn set_prev_close_at(&self, key: &str, close: f64, at_ist: i64) {
        if !(close > 0.0) {
            return;
        }
        if let Ok(mut m) = self.prev_close_at.lock() {
            m.insert(key.to_string(), at_ist);
        }
        let Ok(mut g) = self.quotes.lock() else { return };
        let entry = g
            .entry(key.to_string())
            .or_insert_with(|| json!({ "ltp": 0.0, "at": 0, "live": 1 }));
        let Some(obj) = entry.as_object_mut() else { return };
        obj.insert("close".to_string(), json!((close * 100.0).round() / 100.0));
        let ltp = obj.get("ltp").and_then(|v| v.as_f64()).unwrap_or(0.0);
        let (change, pct) = if ltp > 0.0 {
            let chg = ltp - close;
            (chg, chg / close * 100.0)
        } else {
            (0.0, 0.0)
        };
        obj.insert("change".to_string(), json!((change * 100.0).round() / 100.0));
        obj.insert(
            "change_pct".to_string(),
            json!((pct * 100.0).round() / 100.0),
        );
        let alias = quote_alias(key);
        let mirrored = g.get(key).cloned();
        if let (Some(a), Some(v)) = (alias, mirrored) {
            g.insert(a, v);
        }
    }

    /// Patch the open-interest fields of an existing record (feed OI packet).
    /// Creates a close-only/no-LTP record if the instrument has not ticked yet.
    pub fn patch_oi(&self, key: &str, oi: f64, chg_oi: f64) {
        if !(oi > 0.0) {
            return;
        }
        let Ok(mut g) = self.quotes.lock() else { return };
        let entry = g
            .entry(key.to_string())
            .or_insert_with(|| json!({ "ltp": 0.0, "at": 0, "live": 1 }));
        if let Some(obj) = entry.as_object_mut() {
            obj.insert("oi".to_string(), json!((oi * 100.0).round() / 100.0));
            obj.insert("chg_oi".to_string(), json!((chg_oi * 100.0).round() / 100.0));
        }
        let alias = quote_alias(key);
        let mirrored = g.get(key).cloned();
        if let (Some(a), Some(v)) = (alias, mirrored) {
            g.insert(a, v);
        }
    }

    /// Age in milliseconds of the last LTP-bearing write for `key`. `None` when
    /// the key has never carried a live price (cold/never-subscribed leg) and no
    /// write instant is known - callers treat that as "not fresh".
    pub fn quote_age_ms(&self, key: &str) -> Option<i64> {
        let at = self.quote_at.lock().ok().and_then(|m| m.get(key).copied())?;
        if at <= 0 {
            return None;
        }
        let now = now_millis();
        if now <= 0 {
            return None;
        }
        Some((now - at).max(0))
    }

    /// Raise the recorded high-water LTP for `key` to at least `ltp`.
    fn raise_high(&self, key: &str, ltp: f64) {
        if let Ok(mut h) = self.high_water.lock() {
            let e = h.entry(key.to_string()).or_insert(0.0);
            if ltp > *e {
                *e = ltp;
            }
        }
    }

    /// Highest LTP seen for `key` since the last `reset_high` (0.0 if none).
    pub fn high_of(&self, key: &str) -> f64 {
        self.high_water
            .lock()
            .ok()
            .and_then(|h| h.get(key).copied())
            .unwrap_or(0.0)
    }

    /// Seed/reset the high-water for `key` to `seed` (the entry price). Called
    /// when a position opens so the peak is measured from entry, never from a
    /// higher print that happened before the trade existed. `seed <= 0` clears it.
    pub fn reset_high(&self, key: &str, seed: f64) {
        if let Ok(mut h) = self.high_water.lock() {
            if seed > 0.0 {
                h.insert(key.to_string(), seed);
            } else {
                h.remove(key);
            }
        }
    }

    /// Push a batch of quotes to every `/ws` subscriber. Every non-index entry
    /// is also published under its legacy plain-id alias so prebuilt web clients
    /// (WASM chart / option chain / sidebar JS) keep receiving quotes.
    pub fn broadcast_quotes(&self, map: &HashMap<String, Value>) {
        if map.is_empty() {
            return;
        }
        let mut out: HashMap<String, Value> = map.clone();
        for (k, v) in map {
            if let Some(a) = quote_alias(k) {
                out.entry(a).or_insert_with(|| v.clone());
            }
        }
        self.container_ingest(&out);
        let payload = json!({ "type": "quotes", "data": out }).to_string();
        let _ = self.bc.send(payload);
    }

    /// The live container. Every websocket tick is copied into this shared map
    /// immediately (no batching, no REST), so any running trade can read its
    /// own leg's latest bid/ask/ltp straight from here.
    pub fn container_ingest(&self, map: &HashMap<String, Value>) {
        if map.is_empty() {
            return;
        }
        if let Ok(mut g) = self.container.lock() {
            for (k, v) in map {
                g.insert(k.clone(), v.clone());
                if let Some(a) = quote_alias(k) {
                    g.insert(a, v.clone());
                }
            }
        }
    }

    /// Snapshot of the live container for the requested quote keys.
    pub fn container_take(&self, keys: &[String]) -> HashMap<String, Value> {
        let Ok(g) = self.container.lock() else {
            return HashMap::new();
        };
        keys.iter()
            .filter_map(|k| g.get(k).map(|v| (k.clone(), v.clone())))
            .collect()
    }

    /// Single leg write into the live container, called straight from the
    /// shared websocket tick handler so the container is current the instant a
    /// tick lands (no 150ms flush wait, no REST). Non-index keys also land
    /// under their legacy alias so legacy readers see the same live value.
    pub fn container_put(&self, key: String, value: Value) {
        if let Ok(mut g) = self.container.lock() {
            if let Some(a) = quote_alias(&key) {
                g.insert(a, value.clone());
            }
            g.insert(key, value);
        }
    }

    /// Single leg read from the live container.
    pub fn container_get(&self, key: &str) -> Option<Value> {
        self.container.lock().ok().and_then(|g| g.get(key).cloned())
    }

    /// Mark `key` as live-tick sourced. Called by the websocket tick handler for
    /// every tick-derived quote write so analysis can reject REST-only seeds.
    pub fn mark_tick_sourced(&self, key: &str) {
        if let Ok(mut g) = self.tick_prov.lock() {
            g.insert(key.to_string());
            if let Some(a) = quote_alias(key) {
                g.insert(a);
            }
        }
    }

    /// Whether `key` currently carries state written by a live websocket tick.
    /// There is no age-based gate here: a tick-written quote stays live until
    /// the next tick overwrites it, matching the "update whenever a tick lands"
    /// rule. REST-only seeds are never marked.
    pub fn is_tick_sourced(&self, key: &str) -> bool {
        self.tick_prov
            .lock()
            .map(|g| g.contains(key))
            .unwrap_or(false)
    }
}

impl Default for MarketState {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
pub struct QuoteReq {
    #[serde(default)]
    pub securities: Vec<QuoteSec>,
}

#[derive(Deserialize)]
pub struct QuoteSec {
    #[serde(default)]
    pub security_id: i64,
    #[serde(default)]
    pub exchange_segment: String,
}

pub async fn symbols() -> impl IntoResponse {
    axum::Json(catalog_json())
}

pub async fn commodities() -> impl IntoResponse {
    axum::Json(json!({ "status": "success", "data": commodities_json() }))
}

/// Liquid F&O basket for the "Liquid F&O Stocks" dropdowns: the index-membership
/// watchlists (NIFTY 50 / BANK NIFTY / SENSEX / FINNIFTY / MIDCAP NIFTY) resolved
/// to `{name, securityId}` rows.
pub async fn liquid() -> impl IntoResponse {
    let rows: Vec<Value> = liquid_stocks()
        .into_iter()
        .map(|(sid, name, seg)| json!({ "name": name, "securityId": sid, "segment": seg }))
        .collect();
    axum::Json(json!({ "ok": true, "stocks": rows }))
}

/// Grouped instrument catalogue for the testing-only "Manual Strike Select"
/// picker: cash indices, F&O underlyings and MCX commodities that have listed
/// options. Engine-agnostic, so the real and paper tabs share the exact lists.
pub async fn instruments() -> impl IntoResponse {
    let sc = crate::scrip::get();
    let has_options = |name: &str, seg: &str| -> bool {
        match sc.as_ref() {
            Some(s) => {
                let prefix = crate::scrip::fno_underlying(name);
                !prefix.is_empty() && s.has_options(&prefix, s.fno_exch(seg, &prefix)) != Some(false)
            }
            // Master still warming: list everything and let the chain endpoint
            // answer "no options" for the rare non-derivative index.
            None => true,
        }
    };
    let cat: RawCatalog = serde_json::from_str(catalog_str()).unwrap_or(RawCatalog {
        symbols: Vec::new(),
        watchlists: HashMap::new(),
    });
    let mut indices: Vec<Value> = Vec::new();
    let mut fno: Vec<Value> = Vec::new();
    for row in &cat.symbols {
        let Some(arr) = row.as_array() else { continue };
        let name = arr.first().and_then(|v| v.as_str()).unwrap_or("");
        let sid = arr.get(1).and_then(|v| v.as_i64()).unwrap_or(0);
        let seg = arr.get(2).and_then(|v| v.as_str()).unwrap_or("NSE_EQ");
        if name.is_empty() || sid <= 0 || !has_options(name, seg) {
            continue;
        }
        let item = json!({ "name": name, "security_id": sid, "exchange_segment": seg });
        if arr.iter().any(|v| v.as_str() == Some("Indices")) {
            indices.push(item);
        } else if seg == "NSE_EQ" || seg == "BSE_EQ" {
            fno.push(item);
        }
    }
    let mut commodities: Vec<Value> = Vec::new();
    for c in commodity_rows() {
        if c.has_options {
            commodities.push(json!({
                "name": c.name,
                "security_id": c.security_id,
                "exchange_segment": "MCX_COMM",
                "lot": c.lot,
            }));
        }
    }
    axum::Json(json!({
        "status": "success",
        "data": {
            "indices": indices,
            "fno": fno,
            "commodities": commodities,
            "warming": crate::scrip::warm_status() == "loading",
        }
    }))
}

pub async fn quotes_post(
    State(st): State<DhanState>,
    axum::Json(req): axum::Json<QuoteReq>,
) -> impl IntoResponse {
    let mk = st.market.clone();
    // Quotes come only from a connected Dhan session. Without one the snapshot
    // is empty - never synthetic data.
    let list: Vec<(i64, String)> = req
        .securities
        .iter()
        .filter(|s| s.security_id > 0)
        .map(|s| (s.security_id, s.exchange_segment.clone()))
        .collect();
    // Bookkeeping is cheap and synchronous; the slow Dhan REST round-trip is not.
    // Remember the watch set so the daily-candle backfill can fill change_pct
    // for symbols Dhan reports with net_change == 0 (weekends / pre-open).
    st.register_watch(&list);
    // Any requested security (including option strikes) joins the canonical
    // feed-subscription registry (option contracts promoted to Full).
    st.subscribe_options(&list).await;
    // Serve the cached snapshot immediately and refresh from Dhan in the
    // background (the old app returned cache + refreshed asynchronously), so the
    // sidebar never waits ~2-3s per poll.
    if st.is_connected().await && !list.is_empty() && mk.try_rest(Duration::from_millis(700)) {
        let st2 = st.clone();
        let mk2 = mk.clone();
        let rest_list = list.clone();
        tokio::spawn(async move {
            if let Some(real) = st2.fetch_rest_quotes(&rest_list).await {
                let mut accepted: HashMap<String, Value> = HashMap::new();
                for (k, v) in real {
                    // `set_quote` is the single writer: it keeps the stored
                    // authoritative close when the REST row omits one and always
                    // derives change / change_pct as ltp - close.
                    let ltp = v.get("ltp").and_then(|x| x.as_f64()).unwrap_or(0.0);
                    if ltp <= 0.0 {
                        continue;
                    }
                    mk2.set_quote(k.clone(), v.clone());
                    // The 1s index poll is now the primary index source on
                    // accounts whose WS never pushes IDX_I; keep the option
                    // chain's spot in step with it too.
                    accepted.insert(k.clone(), v.clone());
                    // Also rebroadcast the legacy plain-id alias that prebuilt
                    // web clients (WASM chart / option chain / sidebar) read.
                    if let Some(a) = quote_alias(&k) {
                        accepted.entry(a).or_insert_with(|| v.clone());
                    }
                }
                mk2.broadcast_quotes(&accepted);
            }
            mk2.rest_finished();
        });
    }
    // Return only the securities this caller asked for. Cloning the entire
    // quote cache here meant every 1-5s index poll shipped and parsed the whole
    // watch universe, which was the main source of the UI's "ruk ruk" stutter.
    let map: HashMap<String, Value> = mk
        .quotes
        .lock()
        .map(|g| {
            let mut out: HashMap<String, Value> = HashMap::new();
            for (sid, exch) in &list {
                let k = quote_key(*sid, exch);
                if let Some(v) = g.get(&k) {
                    out.insert(k.clone(), v.clone());
                }
                let legacy = legacy_quote_key(*sid, exch);
                if legacy != k {
                    if let Some(v) = g.get(&legacy) {
                        out.insert(legacy, v.clone());
                    }
                }
            }
            out
        })
        .unwrap_or_default();
    let data = serde_json::to_value(map).unwrap_or_else(|_| json!({}));
    axum::Json(json!({ "status": "success", "data": data, "auth_error": Value::Null }))
}

pub async fn ws_handler(ws: WebSocketUpgrade, State(st): State<DhanState>) -> impl IntoResponse {
    ws.on_upgrade(move |socket| ws_loop(socket, st))
}

/// Client -> server frame asking the live feed to cover a set of securities.
#[derive(Deserialize)]
struct WsSubscribe {
    #[serde(default)]
    securities: Vec<QuoteSec>,
}

async fn ws_loop(mut socket: WebSocket, st: DhanState) {
    use futures_util::StreamExt;
    let mk = st.market.clone();
    let mut rx = mk.bc.subscribe();
    // Send the current snapshot immediately so the client never waits a full tick.
    let snapshot = {
        let data = mk
            .quotes
            .lock()
            .map(|g| Value::Object(g.iter().map(|(k, v)| (k.clone(), v.clone())).collect()))
            .unwrap_or_else(|_| json!({}));
        json!({ "type": "quotes", "data": data }).to_string()
    };
    if socket.send(Message::Text(snapshot)).await.is_err() {
        return;
    }
    loop {
        tokio::select! {
            incoming = socket.next() => {
                match incoming {
                    Some(Ok(Message::Text(text))) => {
                        // App-level liveness ping. A half-open socket keeps
                        // accepting writes but never replies, so the client
                        // needs an echo to prove the link is alive. Answer at
                        // once with a pong.
                        if serde_json::from_str::<Value>(&text)
                            .ok()
                            .and_then(|v| v.get("type").and_then(|t| t.as_str()).map(|s| s == "ping"))
                            .unwrap_or(false)
                        {
                            if socket
                                .send(Message::Text("{\"type\":\"pong\"}".to_string()))
                                .await
                                .is_err()
                            {
                                break;
                            }
                            continue;
                        }
                        // The client declares the securities it wants on screen;
                        // funnel them into the live feed (no REST polling).
                        if let Ok(req) = serde_json::from_str::<WsSubscribe>(&text) {
                            let list: Vec<(i64, String)> = req
                                .securities
                                .iter()
                                .filter(|s| s.security_id > 0)
                                .map(|s| (s.security_id, s.exchange_segment.clone()))
                                .collect();
                            if !list.is_empty() {
                                st.register_watch(&list);
                                st.subscribe_options(&list).await;
                            }
                        }
                    }
                    Some(Ok(Message::Ping(p))) => {
                        let _ = socket.send(Message::Pong(p)).await;
                    }
                    Some(Ok(_)) => {}
                    Some(Err(_)) | None => break,
                }
            }
            broadcast = rx.recv() => {
                match broadcast {
                    Ok(msg) => {
                        if socket.send(Message::Text(msg)).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        // The client fell behind the ring. Rather than silently
                        // skip (which showed a frozen-then-jump price), resend the
                        // full quote snapshot so it resyncs to the current state.
                        let snap = {
                            let data = mk
                                .quotes
                                .lock()
                                .map(|g| Value::Object(g.iter().map(|(k, v)| (k.clone(), v.clone())).collect()))
                                .unwrap_or_else(|_| json!({}));
                            json!({ "type": "quotes", "data": data }).to_string()
                        };
                        if socket.send(Message::Text(snap)).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ist(h: i64, m: i64) -> i64 {
        h * 3600 + m * 60
    }

    #[test]
    fn no_candles_before_regular_session_open() {
        assert!(!ist_session_started(ist(9, 0)));
        assert!(!ist_session_started(ist(9, 14) + 59));
        assert!(ist_session_started(ist(9, 15)));
        assert!(ist_session_started(ist(9, 18)));
    }

    #[test]
    fn seeded_series_is_ready_without_waiting_for_a_tick() {
        let m = MarketState::new();
        let seed = vec![
            Candle { time: 86_400 + ist(9, 15), open: 100.0, high: 101.0, low: 99.0, close: 100.5, volume: 0.0 },
            Candle { time: 86_400 + ist(9, 16), open: 100.5, high: 102.0, low: 100.0, close: 101.0, volume: 0.0 },
            Candle { time: 86_400 + ist(9, 17), open: 101.0, high: 101.5, low: 100.5, close: 101.2, volume: 0.0 },
        ];
        m.seed_bars(7, "NSE_EQ", "1min", seed.clone());
        assert!(m.bars_seeded(7, "NSE_EQ", "1min"));
        assert!(!m.bars_live(7, "NSE_EQ", "1min"));
        // A REST-seeded series is real market history: it is served at once.
        let ready = m.live_bars_for(7, "NSE_EQ", "1min").expect("seeded series ready");
        assert_eq!(ready.len(), 3);
        m.patch_tick(7, "NSE_EQ", 106.0, 86_400 + ist(9, 18));
        assert!(m.bars_live(7, "NSE_EQ", "1min"));
        let after = m.live_bars_for(7, "NSE_EQ", "1min").unwrap();
        assert_eq!(after.last().unwrap().close, 106.0);
    }

    #[test]
    fn patch_tick_ignores_pre_market_window() {
        let m = MarketState::new();
        let seed = vec![
            Candle { time: 86_400 + ist(9, 15), open: 100.0, high: 101.0, low: 99.0, close: 101.2, volume: 0.0 },
            Candle { time: 86_400 + ist(9, 16), open: 101.0, high: 101.5, low: 100.5, close: 101.2, volume: 0.0 },
            Candle { time: 86_400 + ist(9, 17), open: 101.0, high: 101.5, low: 100.5, close: 101.2, volume: 0.0 },
        ];
        m.seed_bars(7, "NSE_EQ", "1min", seed);
        // Pre-market tick must not advance or mark the series live.
        m.patch_tick(7, "NSE_EQ", 555.0, 86_400 + ist(9, 5));
        assert!(!m.bars_live(7, "NSE_EQ", "1min"));
        m.patch_tick(7, "NSE_EQ", 106.0, 86_400 + ist(9, 18));
        let after = m.live_bars_for(7, "NSE_EQ", "1min").unwrap();
        assert_eq!(after.last().unwrap().close, 106.0);
    }

    #[test]
    fn patch_tick_bootstraps_a_wanted_series_without_any_seed() {
        let m = MarketState::new();
        m.want_bars(77, "NSE_FNO", "1min");
        // No REST seed: ticks build the series from scratch.
        m.patch_tick(77, "NSE_FNO", 10.0, 86_400 + ist(9, 18));
        assert!(m.bars_live(77, "NSE_FNO", "1min"));
        // Fewer than 3 bars is still too short to serve.
        assert!(m.live_bars_for(77, "NSE_FNO", "1min").is_none());
        m.patch_tick(77, "NSE_FNO", 10.5, 86_400 + ist(9, 18) + 30);
        m.patch_tick(77, "NSE_FNO", 11.0, 86_400 + ist(9, 19));
        m.patch_tick(77, "NSE_FNO", 12.0, 86_400 + ist(9, 20));
        let bars = m.live_bars_for(77, "NSE_FNO", "1min").expect("tick-bootstrapped series");
        assert_eq!(bars.len(), 3);
        assert_eq!(bars[0].close, 10.5);
        assert_eq!(bars[1].close, 11.0);
        assert_eq!(bars[2].close, 12.0);
    }

    #[test]
    fn patch_tick_updates_last_bar_when_bucket_is_older() {
        let m = MarketState::new();
        let seed = vec![
            Candle { time: 86_400 + ist(9, 15), open: 100.0, high: 101.0, low: 99.0, close: 100.5, volume: 0.0 },
            Candle { time: 86_400 + ist(9, 16), open: 100.5, high: 102.0, low: 100.0, close: 101.0, volume: 0.0 },
            Candle { time: 86_400 + ist(9, 17), open: 101.0, high: 101.5, low: 100.5, close: 101.2, volume: 0.0 },
        ];
        m.seed_bars(8, "NSE_EQ", "1min", seed);
        // Tick bucket is older than the last bar (clock skew / bar-end): the
        // tick must still update the last bar instead of being dropped.
        m.patch_tick(8, "NSE_EQ", 108.0, 86_400 + ist(9, 16) + 30);
        let bars = m.live_bars_for(8, "NSE_EQ", "1min").unwrap();
        assert_eq!(bars.len(), 3);
        assert_eq!(bars.last().unwrap().close, 108.0);
        assert_eq!(bars.last().unwrap().high, 108.0);
    }

    #[test]
    fn seed_failure_backoff_and_no_data_state() {
        let m = MarketState::new();
        assert!(m.seed_retry_ready(9, "NSE_FNO", "1min"));
        m.note_seed_failure(9, "NSE_FNO", "1min", false);
        assert!(!m.seed_retry_ready(9, "NSE_FNO", "1min"));
        assert!(!m.bars_no_data(9, "NSE_FNO", "1min"));
        m.clear_seed_failure(9, "NSE_FNO", "1min");
        assert!(m.seed_retry_ready(9, "NSE_FNO", "1min"));
        m.note_seed_failure(9, "NSE_FNO", "1min", true);
        assert!(m.bars_no_data(9, "NSE_FNO", "1min"));
        assert!(!m.seed_retry_ready(9, "NSE_FNO", "1min"));
    }

    #[test]
    fn pinned_series_survives_capacity_eviction() {
        let m = MarketState::new();
        let seed = |t: i64| vec![
            Candle { time: t, open: 1.0, high: 1.0, low: 1.0, close: 1.0, volume: 0.0 },
            Candle { time: t + 60, open: 1.0, high: 1.0, low: 1.0, close: 1.0, volume: 0.0 },
            Candle { time: t + 120, open: 1.0, high: 1.0, low: 1.0, close: 1.0, volume: 0.0 },
        ];
        m.pin_series(1, "NSE_FNO");
        m.seed_bars(1, "NSE_FNO", "1min", seed(86_400 + ist(9, 15)));
        for sid in 1000..1000 + LIVE_BARS_CAP as i64 + 10 {
            m.seed_bars(sid, "NSE_EQ", "1min", seed(86_400 + ist(9, 15)));
        }
        assert!(m.live_bars_for(1, "NSE_FNO", "1min").is_some());
        m.unpin_series(1, "NSE_FNO");
    }

    #[test]
    fn persisted_snapshot_round_trips() {
        let m = MarketState::new();
        let seed = vec![
            Candle { time: 86_400 + ist(9, 15), open: 100.0, high: 101.0, low: 99.0, close: 100.5, volume: 0.0 },
            Candle { time: 86_400 + ist(9, 16), open: 100.5, high: 102.0, low: 100.0, close: 101.0, volume: 0.0 },
            Candle { time: 86_400 + ist(9, 17), open: 101.0, high: 101.5, low: 100.5, close: 101.2, volume: 0.0 },
        ];
        m.seed_bars(7, "NSE_EQ", "1min", seed);
        let snap = m.snapshot_seeded();
        assert_eq!(snap.len(), 1);
        let m2 = MarketState::new();
        assert_eq!(m2.load_seeded(&snap), 1);
        assert!(m2.bars_seeded(7, "NSE_EQ", "1min"));
        assert_eq!(m2.live_bars_for(7, "NSE_EQ", "1min").unwrap().len(), 3);
    }

    #[test]
    fn a_tick_never_advances_a_different_segment_with_the_same_id() {
        let m = MarketState::new();
        let nifty = vec![
            Candle { time: 86_400 + ist(9, 15), open: 22_900.0, high: 22_910.0, low: 22_890.0, close: 22_905.0, volume: 0.0 },
            Candle { time: 86_400 + ist(9, 16), open: 22_905.0, high: 22_920.0, low: 22_900.0, close: 22_915.0, volume: 0.0 },
            Candle { time: 86_400 + ist(9, 17), open: 22_915.0, high: 22_925.0, low: 22_910.0, close: 22_920.0, volume: 0.0 },
        ];
        m.seed_bars(13, "IDX_I", "1min", nifty.clone());
        // An ABB tick must not mark or advance the NIFTY series.
        m.patch_tick(13, "NSE_EQ", 6854.0, 86_400 + ist(9, 18));
        assert!(!m.bars_live(13, "IDX_I", "1min"));
        assert!(m.live_bars_for(13, "NSE_EQ", "1min").is_none());
        m.patch_tick(13, "IDX_I", 22_930.0, 86_400 + ist(9, 18));
        assert!(m.bars_live(13, "IDX_I", "1min"));
        let n = m.live_bars_for(13, "IDX_I", "1min").unwrap();
        assert_eq!(n.last().unwrap().close, 22_930.0);
        assert!(m.live_bars_for(13, "NSE_EQ", "1min").is_none());
    }

    #[test]
    fn session_gate_rejects_weekend_and_after_close() {
        // 1970-01-01 was a Thursday; day 7 is the following Thursday.
        let thu = 7 * 86_400;
        let fri = 8 * 86_400;
        let sat = 9 * 86_400;
        let sun = 10 * 86_400;
        assert!(ist_weekday(thu + ist(10, 0)));
        assert!(ist_session_started(thu + ist(10, 0)));
        assert!(market_session_open(thu + ist(10, 0)));
        assert!(!market_session_open(thu + ist(9, 0)));
        assert!(!market_session_open(thu + ist(23, 45)));
        assert!(!ist_weekday(sat + ist(10, 0)));
        assert!(!ist_weekday(sun + ist(10, 0)));
        assert!(!market_session_open(sat + ist(10, 0)));
        assert!(!market_session_open(sun + ist(10, 0)));
        // Friday late MCX session is still open.
        assert!(market_session_open(fri + ist(23, 0)));
    }

    #[test]
    fn tick_provenance_distinguishes_live_ticks_from_rest_seed() {
        let m = MarketState::new();
        let key = quote_key(303, "NSE_FNO");
        m.set_quote(key.clone(), json!({ "ltp": 100.0 }));
        assert!(!m.is_tick_sourced(&key));
        m.mark_tick_sourced(&key);
        assert!(m.is_tick_sourced(&key));
    }

    #[test]
    fn ltp_only_packets_carry_cumulative_analytics() {
        let m = MarketState::new();
        let key = quote_key(303, "NSE_FNO");
        m.set_quote(key.clone(), json!({ "ltp": 100.0 }));
        // Volume / OI are cumulative and still carry over an LTP-only packet.
        m.set_quote(key.clone(), json!({ "ltp": 102.0, "volume": 5000.0, "oi": 1200.0 }));
        m.set_quote(key.clone(), json!({ "ltp": 103.0 }));
        let carried = m.quotes.lock().unwrap().get(&key).cloned().unwrap();
        assert_eq!(carried.get("volume").and_then(|v| v.as_f64()), Some(5000.0));
        assert_eq!(carried.get("oi").and_then(|v| v.as_f64()), Some(1200.0));
    }

    #[test]
    fn change_is_always_ltp_minus_authoritative_close() {
        let m = MarketState::new();
        let key = quote_key(404, "NSE_FNO");
        // A close-only record seeds the authoritative previous close first.
        m.set_prev_close(&key, 100.0);
        m.set_quote(key.clone(), json!({ "ltp": 104.0 }));
        let q = m.quotes.lock().unwrap().get(&key).cloned().unwrap();
        assert_eq!(q.get("close").and_then(|v| v.as_f64()), Some(100.0));
        assert_eq!(q.get("change").and_then(|v| v.as_f64()), Some(4.0));
        assert_eq!(q.get("change_pct").and_then(|v| v.as_f64()), Some(4.0));
        // A later depthless tick with no close keeps the stored close.
        m.set_quote(key.clone(), json!({ "ltp": 97.5 }));
        let q2 = m.quotes.lock().unwrap().get(&key).cloned().unwrap();
        assert_eq!(q2.get("close").and_then(|v| v.as_f64()), Some(100.0));
        assert_eq!(q2.get("change").and_then(|v| v.as_f64()), Some(-2.5));
        // When no close is known the change stays 0 (never fabricated from LTP).
        let k2 = quote_key(405, "NSE_FNO");
        m.set_quote(k2.clone(), json!({ "ltp": 50.0 }));
        let q3 = m.quotes.lock().unwrap().get(&k2).cloned().unwrap();
        assert_eq!(q3.get("close").and_then(|v| v.as_f64()), Some(0.0));
        assert_eq!(q3.get("change").and_then(|v| v.as_f64()), Some(0.0));
    }

    #[test]
    fn stale_prev_close_from_an_earlier_day_is_rejected() {
        let m = MarketState::new();
        let key = quote_key(406, "NSE_FNO");
        let yesterday = m.tick_clock_ist() - 86_400;
        m.set_prev_close_at(&key, 100.0, yesterday);
        assert_eq!(m.prev_close_of(&key), None);
        // With no valid close the quote's change must stay 0, never derived from
        // yesterday's stored close.
        m.set_quote(key.clone(), json!({ "ltp": 105.0 }));
        let q = m.quotes.lock().unwrap().get(&key).cloned().unwrap();
        assert_eq!(q.get("close").and_then(|v| v.as_f64()), Some(0.0));
        assert_eq!(q.get("change").and_then(|v| v.as_f64()), Some(0.0));
        // A same-day close is accepted.
        m.set_prev_close(&key, 100.0);
        assert_eq!(m.prev_close_of(&key), Some(100.0));
    }

    #[test]
    fn high_water_keeps_intra_tick_peak_after_a_lower_print() {
        let m = MarketState::new();
        let key = quote_key(101, "NFO");
        // A brief spike to 105 ...
        m.set_quote(key.clone(), json!({ "ltp": 105.0 }));
        // ... then the price falls back before the guardian wakes. The published
        // quote only keeps the LATEST print, ...
        m.set_quote(key.clone(), json!({ "ltp": 96.5 }));
        // ... but the high-water must still remember the spike.
        assert_eq!(m.high_of(&key), 105.0);
        // The published cache itself is unchanged: it holds the latest print.
        let latest = m
            .quotes
            .lock()
            .unwrap()
            .get(&key)
            .unwrap()
            .get("ltp")
            .unwrap()
            .as_f64()
            .unwrap();
        assert_eq!(latest, 96.5);
    }

    #[test]
    fn quote_age_is_unknown_until_a_live_price_is_written() {
        let m = MarketState::new();
        let key = quote_key(202, "NFO");
        // Never written -> no known write instant.
        assert_eq!(m.quote_age_ms(&key), None);
        // A zero/invalid LTP is not a price write, so the age stays unknown.
        m.set_quote(key.clone(), json!({ "ltp": 0.0 }));
        assert_eq!(m.quote_age_ms(&key), None);
        // A real price stamps the write; the age is a small, non-negative value.
        m.set_quote(key.clone(), json!({ "ltp": 42.0 }));
        let age = m.quote_age_ms(&key).expect("age after a live write");
        assert!((0..=5_000).contains(&age), "fresh write age should be tiny, got {age}");
    }

    #[test]
    fn high_water_resets_to_entry_seed_and_only_rises() {
        let m = MarketState::new();
        let key = quote_key(202, "NFO");
        m.set_quote(key.clone(), json!({ "ltp": 130.0 }));
        // A new position enters at 100: the peak is measured from entry, not from
        // the pre-entry 130 print.
        m.reset_high(&key, 100.0);
        assert_eq!(m.high_of(&key), 100.0);
        // A later print above entry ratchets it up.
        m.set_quote(key.clone(), json!({ "ltp": 112.0 }));
        assert_eq!(m.high_of(&key), 112.0);
        // A print below entry never lowers it.
        m.set_quote(key.clone(), json!({ "ltp": 90.0 }));
        assert_eq!(m.high_of(&key), 112.0);
    }

    #[test]
    fn liquid_basket_resolves_stock_rows_not_colliding_indices() {
        // The shipped catalog reuses ids: `25` is BANK NIFTY on IDX_I and
        // ADANIENT on NSE_EQ. A liquid pick must always build the STOCK option,
        // so both the universe and the resolver have to prefer the equity row.
        let basket = liquid_stocks();
        assert!(basket.len() > 50, "liquid basket too small: {}", basket.len());
        let adanient = basket
            .iter()
            .find(|(sid, _, _)| *sid == 25)
            .expect("ADANIENT (sid 25) must be in the liquid basket");
        assert_eq!(adanient.1, "ADANIENT");
        assert_eq!(adanient.2, "NSE_EQ");
        // The universe carries the real name, never the index that shares the id.
        assert!(basket.iter().all(|(_, name, seg)| !name.is_empty() && seg == "NSE_EQ"));
        // And the resolver agrees.
        let (name, seg, inst) = equity_meta(25).expect("sid 25 must resolve");
        assert_eq!(name, "ADANIENT");
        assert_eq!(seg, "NSE_EQ");
        assert_eq!(inst, "EQUITY");
        // An explicit index id still resolves as an index through symbol_meta.
        let (idx_name, idx_seg, _) = symbol_meta(13).expect("sid 13 must resolve");
        assert_eq!(idx_name, "NIFTY 50");
        assert_eq!(idx_seg, "IDX_I");
    }

    #[test]
    fn commodities_never_serve_the_old_fake_fallback_ids() {
        // Regression: the ships-a-static-list fallback used ids 500001..500015,
        // which are not MCX contracts at all (some are unrelated BSE equities,
        // most do not exist). Every commodity row must come from the scrip
        // master; while it warms the list is empty rather than fake.
        let rows = commodity_rows();
        assert!(
            rows.iter().all(|c| !(500001..=500015).contains(&c.security_id)),
            "fake fallback ids must never be served: {:?}",
            rows.iter().map(|c| c.security_id).collect::<Vec<_>>()
        );
    }

    #[test]
    fn commodities_json_flags_the_warm_state() {
        // The UI relies on `warming` to retry instead of caching an empty list.
        let payload = commodities_json();
        assert!(payload.get("commodities").is_some());
        assert!(payload.get("warming").is_some());
        assert!(payload.get("failed").is_some());
    }

    #[test]
    fn live_contract_check_is_conservative_while_warming() {
        // While the master is loading the strict check must NOT declare a saved
        // id dead - otherwise a restart would wipe the operator's commodity
        // picks from an incomplete view.
        assert_eq!(commodity_is_live_contract(500001), None);
        assert_eq!(commodity_is_live_contract(573422), None);
    }

    #[test]
    fn live_contract_check_does_not_reject_non_commodity_ids_when_ready() {
        // `commodity_has_options` is called for every option underlying, so it
        // must stay permissive for index/stock ids (regression guard for a
        // stricter version that would have broken NIFTY/stock chains).
        assert_eq!(commodity_has_options(13), None);
        assert_eq!(commodity_has_options(2885), None);
    }
}
