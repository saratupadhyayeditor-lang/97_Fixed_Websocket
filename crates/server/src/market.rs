//! Market-data sidebar backend: symbol catalog, MCX commodity list and the
//! `/ws` push channel.
//!
//! Quotes come only from the live Dhan session (REST snapshot + websocket
//! feed). The JSON shapes deliberately match the old app so the same UI
//! contract applies.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::response::IntoResponse;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::{broadcast, Notify};

use algo_core::model::Candle;

use crate::broker::DhanState;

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

/// Bucket size (seconds) of a chart timeframe for live bar patching. Weekly and
/// longer frames are intentionally excluded (0 = not tick-patchable), because
/// bucketing them needs calendar logic rather than a fixed step.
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

/// IST seconds-of-day at which the regular session opens. The pre-open call
/// auction (IST 09:00-09:15) is not a real trading session, so a tick in that
/// window must not seed or advance a bar - otherwise the engine starts on a
/// pre-market candle that never exists on the real chart. Applied to every
/// timeframe; the MCX evening session (till 23:30) is unaffected because only
/// the morning pre-09:15 window is gated.
pub const IST_SESSION_OPEN_SECS: i64 = 9 * 3600 + 15 * 60;

/// Whether a tick timestamped `now_ist` (epoch seconds whose clock value is IST)
/// belongs to the regular session and may form/advance a candle.
pub fn ist_session_started(now_ist: i64) -> bool {
    now_ist.rem_euclid(86_400) >= IST_SESSION_OPEN_SECS
}

/// Bound on the number of tick-maintained candle series kept in memory.
const LIVE_BARS_CAP: usize = 2048;

/// Old-app quote cache key: indices live under `IDX_I:<sid>`; everything else is
/// the plain security id so an equity and an index can never collide.
pub fn quote_key(sid: i64, exch: &str) -> String {
    match exch.to_uppercase().as_str() {
        "NSE" | "BSE" | "IDX_I" => format!("IDX_I:{}", sid),
        _ => sid.to_string(),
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
    /// Bounds the upstream Dhan REST snapshot traffic.
    rest_gate: Arc<Mutex<RestGate>>,
    /// Tick-native candle series per `{security_id}:{timeframe}`, kept fresh by
    /// patching the forming bar from the live websocket feed. This is what
    /// removes the REST candle round-trip (and its ~2s staleness) from the
    /// entry hot path.
    live_bars: Arc<Mutex<HashMap<String, LiveBars>>>,
    /// Reverse index `"{segment}:{security_id}" -> [bar keys]` so a tick only
    /// touches the handful of series that track that exact (segment, security)
    /// pair. The segment is part of the key because a Dhan security id is NOT
    /// unique across segments (e.g. 13 is both NIFTY 50 on IDX_I and ABB on
    /// NSE_EQ); without it an ABB tick would advance the NIFTY candle series.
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
    /// Wall-clock (ms) of the last write that carried a valid two-sided book
    /// (bid > 0, ask > 0, ask >= bid). A quote may keep ticking its LTP on a
    /// depthless packet while the bid/ask it once had is carried forward - this
    /// stamp lets execution tell a FRESH book from a fossil and refuse to trade
    /// on depth that is no longer live.
    book_at: Arc<Mutex<HashMap<String, i64>>>,
    /// Per-quote running book LOW-water (best ask low for shorts), so a short
    /// paper leg's profit peak can be measured off its mark (the ask) the same
    /// way a long's is measured off the bid high-water.
    low_water: Arc<Mutex<HashMap<String, f64>>>,
}

/// A live, tick-maintained candle series.
struct LiveBars {
    candles: Vec<Candle>,
    updated: Instant,
}

/// Series key for the live candle store. The EXCHANGE SEGMENT is part of the key
/// because a Dhan security id is NOT unique across segments: id 13 is NIFTY 50 on
/// `IDX_I` and ABB on `NSE_EQ`, id 25 is BANKNIFTY on `IDX_I` and a stock on
/// `NSE_EQ`, and so on. Without the segment an NSE_EQ tick would advance (and a
/// seeded NSE_EQ chart would overwrite) the index series - which corrupted the
/// NIFTY candle series and flipped the NIFTY Trend Following read.
fn bar_series_key(sec_id: i64, exch: &str, tf: &str) -> String {
    format!("{}:{}:{}", exch.to_uppercase(), sec_id, tf)
}

/// Owner key for the reverse tick index: everything that tracks one exact
/// `(segment, security_id)` pair, across all timeframes.
fn bar_owner_key(sec_id: i64, exch: &str) -> String {
    format!("{}:{}", exch.to_uppercase(), sec_id)
}

impl MarketState {
    pub fn new() -> Self {
        // Deep enough that a slow client / tick burst does not silently drop
        // quote frames (the old depth of 16 was the source of the "jumpy" repaint
        // where a batch arrived only after a stall). Even if a client still lags
        // past this ring, `ws_loop` resyncs it with a full snapshot.
        let (bc, _) = broadcast::channel(1024);
        MarketState {
            quotes: Arc::new(Mutex::new(HashMap::new())),
            bc,
            rest_gate: Arc::new(Mutex::new(RestGate::default())),
            live_bars: Arc::new(Mutex::new(HashMap::new())),
            bar_index: Arc::new(Mutex::new(HashMap::new())),
            tick_notify: Arc::new(Notify::new()),
            locked_keys: Arc::new(Mutex::new(HashSet::new())),
            high_water: Arc::new(Mutex::new(HashMap::new())),
            quote_at: Arc::new(Mutex::new(HashMap::new())),
            book_at: Arc::new(Mutex::new(HashMap::new())),
            low_water: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Handle to await on for the next applied market tick.
    pub fn tick_notify(&self) -> Arc<Notify> {
        self.tick_notify.clone()
    }

    /// Seed (or refresh) a live candle series from a REST fetch. After this the
    /// series is advanced by ticks, so the next scan reads it without a REST
    /// call.
    pub fn seed_bars(&self, sec_id: i64, exch: &str, tf: &str, candles: Vec<Candle>) {
        if sec_id <= 0 || candles.len() < 3 {
            return;
        }
        let key = bar_series_key(sec_id, exch, tf);
        let owner = bar_owner_key(sec_id, exch);
        // Evict the least-recently-updated series when full so a long session
        // that resolves many option strikes cannot grow memory without bound.
        let evict: Option<String> = {
            let Ok(bars) = self.live_bars.lock() else { return };
            if bars.len() >= LIVE_BARS_CAP && !bars.contains_key(&key) {
                bars.iter().min_by_key(|(_, b)| b.updated).map(|(k, _)| k.clone())
            } else {
                None
            }
        };
        if let Some(old) = evict {
            // The series key is "{exch}:{sec}:{tf}"; the owner index drops the tf.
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
            bars.insert(
                key.clone(),
                LiveBars {
                    candles,
                    updated: Instant::now(),
                },
            );
        }
        if let Ok(mut idx) = self.bar_index.lock() {
            let list = idx.entry(owner).or_default();
            if !list.contains(&key) {
                list.push(key);
            }
        }
    }

    /// Live series for `(sec_id, exch, tf)` when it is younger than `max_age` and
    /// has enough bars to evaluate a strategy.
    pub fn live_bars_for(&self, sec_id: i64, exch: &str, tf: &str, max_age: Duration) -> Option<Vec<Candle>> {
        let key = bar_series_key(sec_id, exch, tf);
        let bars = self.live_bars.lock().ok()?;
        let lb = bars.get(&key)?;
        if lb.candles.len() >= 3 && lb.updated.elapsed() <= max_age {
            Some(lb.candles.clone())
        } else {
            None
        }
    }

    /// Advance every live series tracking `sec_id` with a fresh trade price.
    /// `now_ist` is the IST wall-clock second the candle timestamps use.
    pub fn patch_tick(&self, sec_id: i64, exch: &str, price: f64, now_ist: i64) {
        if sec_id <= 0 || price <= 0.0 {
            return;
        }
        // No candle forms before the regular session opens (IST 09:15). The
        // pre-open call auction streams indicative ticks that would otherwise
        // create a pre-market bar the real chart never shows.
        if !ist_session_started(now_ist) {
            return;
        }
        let owner = bar_owner_key(sec_id, exch);
        let keys = match self.bar_index.lock() {
            Ok(idx) => match idx.get(&owner) {
                Some(k) if !k.is_empty() => k.clone(),
                _ => {
                    self.tick_notify.notify_waiters();
                    return;
                }
            },
            Err(_) => return,
        };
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
                    }
                    // Out-of-order tick: keep the bar, ignore the price.
                    _ => {}
                }
                lb.updated = Instant::now();
            }
        }
        self.tick_notify.notify_waiters();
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
    ///  - A two-sided book is stored ONLY when the incoming write itself carries
    ///    a valid bid/ask, stamped `book_at`. A depthless write (Ticker/Quote
    ///    packet or a REST row without depth) clears bid/ask/book_at: no
    ///    carried-forward fossil depth can survive as the live touch.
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
        let now_ms = now_millis();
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

        // Authoritative previous close: incoming value wins; otherwise keep the
        // record's existing authoritative close. Never fabricate one from LTP.
        let incoming_close = value
            .get("close")
            .and_then(|v| v.as_f64())
            .filter(|c| *c > 0.0);
        let prev_close = incoming_close.or_else(|| {
            g.get(&key)
                .and_then(|e| e.get("close"))
                .and_then(|c| c.as_f64())
                .filter(|c| *c > 0.0)
        });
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

        // A valid two-sided book needs a positive size on BOTH sides. A
        // price-only snapshot (bid_qty/ask_qty 0 or missing) is stale/empty
        // depth at the exchange and must never become the executable touch.
        let incoming_book = value
            .get("bid")
            .and_then(|v| v.as_f64())
            .zip(value.get("ask").and_then(|v| v.as_f64()))
            .zip(value.get("bid_qty").and_then(|v| v.as_i64()))
            .zip(value.get("ask_qty").and_then(|v| v.as_i64()))
            .map(|(((b, a), bq), aq)| (b, a, bq, aq))
            .filter(|(b, a, bq, aq)| *b > 0.0 && *a > 0.0 && *a >= *b && *bq > 0 && *aq > 0);
        match incoming_book {
            Some((b, a, _bq, _aq)) => {
                if let Some(obj) = value.as_object_mut() {
                    if now_ms > 0 {
                        obj.insert("book_at".to_string(), json!(now_ms));
                    }
                }
                if let Ok(mut m) = self.book_at.lock() {
                    m.insert(key.clone(), now_ms);
                }
                let _ = (b, a);
            }
            None => {
                // Depthless write is authoritative for the book: drop any
                // previously cached touch so stale depth is never mistaken for
                // the live book.
                if let Some(obj) = value.as_object_mut() {
                    obj.remove("bid");
                    obj.remove("ask");
                    obj.remove("book_at");
                }
                if let Ok(mut m) = self.book_at.lock() {
                    m.remove(&key);
                }
            }
        }

        // Cumulative session analytics (volume / OI / greeks) are not a live
        // touch: keep the stored values when an incoming LTP-only packet omits
        // them. Bid/ask are NEVER carried this way - a depthless write clears
        // the touch above.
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
        let book_after = value
            .get("bid")
            .and_then(|v| v.as_f64())
            .zip(value.get("ask").and_then(|v| v.as_f64()))
            .zip(value.get("bid_qty").and_then(|v| v.as_i64()))
            .zip(value.get("ask_qty").and_then(|v| v.as_i64()))
            .map(|(((b, a), bq), aq)| (b, a, bq, aq))
            .filter(|(b, a, bq, aq)| *b > 0.0 && *a > 0.0 && *a >= *b && *bq > 0 && *aq > 0)
            .map(|(b, a, _, _)| (b, a));
        g.insert(key.clone(), value);
        drop(g);
        // Ratchet the high-water at the write point (the ONLY place the latest
        // LTP is captured). A guardian that wakes on coalesced ticks then reads
        // this map and sees the true spike instead of only the surviving print.
        if last_ltp > 0.0 {
            if let Ok(mut m) = self.quote_at.lock() {
                m.insert(key.clone(), now_millis());
            }
            self.raise_high(&key, last_ltp);
        }
        // The exit-side touch (best BID for a long) is what paper positions are
        // marked and triggered against, so its high-water must be tracked
        // separately from the traded LTP high.
        if let Some((bid, ask)) = book_after {
            self.raise_high(&format!("{key}|bid"), bid);
            self.raise_high(&format!("{key}|ask"), ask);
            self.lower_low(&format!("{key}|ask"), ask);
            self.lower_low(&format!("{key}|bid"), bid);
        }
    }

    /// Authoritative previous close currently stored in the record, if any.
    pub fn prev_close_of(&self, key: &str) -> Option<f64> {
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
        if !(close > 0.0) {
            return;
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

    /// Age in milliseconds of the last two-sided-book-bearing write for `key`.
    /// `None` when no valid bid/ask has ever been seen for the key. A carried-
    /// forward book keeps its ORIGINAL stamp, so a fossil book shows its true
    /// age instead of looking fresh because its LTP kept ticking.
    pub fn book_age_ms(&self, key: &str) -> Option<i64> {
        let at = self.book_at.lock().ok().and_then(|m| m.get(key).copied())?;
        if at <= 0 {
            return None;
        }
        let now = now_millis();
        if now <= 0 {
            return None;
        }
        Some((now - at).max(0))
    }

    /// The live two-sided book for `key` ONLY when it is younger than
    /// `max_age_ms`: `Some((bid, ask, age_ms))`. Stale or missing books are
    /// returned as `None` so callers can refuse to price off a frozen touch.
    pub fn fresh_book(&self, key: &str, max_age_ms: i64) -> Option<(f64, f64, i64)> {
        let age = self.book_age_ms(key)?;
        if age > max_age_ms {
            return None;
        }
        let q = self.quotes.lock().ok()?;
        let v = q.get(key)?;
        let bid = v.get("bid").and_then(|x| x.as_f64()).unwrap_or(0.0);
        let ask = v.get("ask").and_then(|x| x.as_f64()).unwrap_or(0.0);
        let bid_qty = v.get("bid_qty").and_then(|x| x.as_i64()).unwrap_or(0);
        let ask_qty = v.get("ask_qty").and_then(|x| x.as_i64()).unwrap_or(0);
        if bid > 0.0 && ask > 0.0 && ask >= bid && bid_qty > 0 && ask_qty > 0 {
            Some((bid, ask, age))
        } else {
            None
        }
    }

    /// Test-only: backdate the book freshness stamp for `key` by `age_ms` so a
    /// test can exercise the stale-book guard without sleeping.
    #[cfg(test)]
    pub fn age_book_for_test(&self, key: &str, age_ms: i64) {
        let at = now_millis() - age_ms.max(0);
        if let Ok(mut m) = self.book_at.lock() {
            if let Some(slot) = m.get_mut(key) {
                *slot = at;
            }
        }
        if let Ok(mut g) = self.quotes.lock() {
            if let Some(obj) = g.get_mut(key).and_then(|v| v.as_object_mut()) {
                obj.insert("book_at".to_string(), json!(at));
            }
        }
    }

    /// Record a valid two-sided book directly (used by quote seeders that fill
    /// the cache without going through `set_quote`). Keeps `book_at` in step.
    pub fn mark_book(&self, key: &str) {
        if let Ok(mut m) = self.book_at.lock() {
            m.insert(key.to_string(), now_millis());
        }
    }

    /// Drop the cached bid/ask and its freshness stamp for `key` (the LTP is
    /// kept). Used when a quote snapshot proves the instrument currently has no
    /// live two-sided depth, so a carried-forward fossil book is not mistaken
    /// for a live touch.
    pub fn clear_book(&self, key: &str) {
        if let Ok(mut m) = self.book_at.lock() {
            m.remove(key);
        }
        if let Ok(mut g) = self.quotes.lock() {
            if let Some(obj) = g.get_mut(key).and_then(|v| v.as_object_mut()) {
                obj.remove("bid");
                obj.remove("ask");
                obj.remove("book_at");
            }
        }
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

    fn lower_low(&self, key: &str, ltp: f64) {
        if let Ok(mut h) = self.low_water.lock() {
            let e = h.entry(key.to_string()).or_insert(0.0);
            if *e <= 0.0 || ltp < *e {
                *e = ltp;
            }
        }
    }

    /// Lowest price seen for `key` since the last `reset_high` (0.0 if none).
    pub fn low_of(&self, key: &str) -> f64 {
        self.low_water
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
        if let Ok(mut h) = self.low_water.lock() {
            if seed > 0.0 {
                h.insert(key.to_string(), seed);
            } else {
                h.remove(key);
            }
        }
    }

    /// Push a batch of quotes to every `/ws` subscriber.
    pub fn broadcast_quotes(&self, map: &HashMap<String, Value>) {
        if map.is_empty() {
            return;
        }
        let payload = json!({ "type": "quotes", "data": map }).to_string();
        let _ = self.bc.send(payload);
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
                    if let Some(sid) = k
                        .strip_prefix("IDX_I:")
                        .and_then(|s| s.parse::<i64>().ok())
                    {
                        if ltp > 0.0 {
                            crate::optionchain::set_index_spot(sid, ltp);
                        }
                    }
                    accepted.insert(k.clone(), v.clone());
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
            list.iter()
                .filter_map(|(sid, exch)| {
                    let k = quote_key(*sid, exch);
                    g.get(&k).map(|v| (k, v.clone()))
                })
                .collect()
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
        // Pre-open call auction (09:00-09:14:59) must not form a candle.
        assert!(!ist_session_started(ist(9, 0)));
        assert!(!ist_session_started(ist(9, 14) + 59));
        assert!(!ist_session_started(ist(8, 59) + 59));
        assert!(!ist_session_started(0));
        // Regular session onward forms candles, through the MCX evening close.
        assert!(ist_session_started(ist(9, 15)));
        assert!(ist_session_started(ist(15, 30)));
        assert!(ist_session_started(ist(23, 30)));
    }

    #[test]
    fn depthless_tick_clears_the_book_immediately() {
        let m = MarketState::new();
        let key = quote_key(303, "NSE_FNO");
        // A real two-sided book arrives first.
        m.set_quote(
            key.clone(),
            json!({ "ltp": 100.0, "bid": 99.5, "ask": 100.5, "bid_qty": 5, "ask_qty": 5 }),
        );
        assert!(m.book_age_ms(&key).is_some());
        assert!(m.fresh_book(&key, 5_000).is_some());
        // A depthless write is authoritative for the book: the stale touch is
        // dropped at once (never carried as a fossil), while the LTP survives.
        m.set_quote(key.clone(), json!({ "ltp": 101.0 }));
        let after = m.quotes.lock().unwrap().get(&key).cloned().unwrap();
        assert_eq!(after.get("ltp").and_then(|v| v.as_f64()), Some(101.0));
        assert!(after.get("bid").is_none(), "depthless write must drop bid");
        assert!(after.get("ask").is_none(), "depthless write must drop ask");
        assert!(after.get("book_at").is_none(), "depthless write must drop book_at");
        assert!(m.book_age_ms(&key).is_none());
        assert!(m.fresh_book(&key, 5_000).is_none());
        // Volume / OI are cumulative and still carry over an LTP-only packet.
        m.set_quote(key.clone(), json!({ "ltp": 102.0, "volume": 5000.0, "oi": 1200.0 }));
        m.set_quote(key.clone(), json!({ "ltp": 103.0 }));
        let carried = m.quotes.lock().unwrap().get(&key).cloned().unwrap();
        assert_eq!(carried.get("volume").and_then(|v| v.as_f64()), Some(5000.0));
        assert_eq!(carried.get("oi").and_then(|v| v.as_f64()), Some(1200.0));
        assert!(m.fresh_book(&key, 5_000).is_none());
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
    fn patch_tick_ignores_pre_market_window() {
        let m = MarketState::new();
        // Seed a previous-day last bar so the series is tick-patchable.
        let seed = vec![
            Candle { time: 86_400 + ist(9, 15), open: 100.0, high: 101.0, low: 99.0, close: 100.5, volume: 0.0 },
            Candle { time: 86_400 + ist(9, 16), open: 100.5, high: 102.0, low: 100.0, close: 101.0, volume: 0.0 },
            Candle { time: 86_400 + ist(9, 17), open: 101.0, high: 101.5, low: 100.5, close: 101.2, volume: 0.0 },
        ];
        m.seed_bars(7, "NSE_EQ", "1min", seed.clone());
        // A pre-open tick must leave the series untouched.
        m.patch_tick(7, "NSE_EQ", 555.0, 86_400 + ist(9, 5));
        let before = m.live_bars_for(7, "NSE_EQ", "1min", Duration::from_secs(60)).unwrap();
        assert_eq!(before.len(), seed.len());
        assert_eq!(before.last().unwrap().close, 101.2);
        // The first post-open tick advances the series.
        m.patch_tick(7, "NSE_EQ", 106.0, 86_400 + ist(9, 18));
        let after = m.live_bars_for(7, "NSE_EQ", "1min", Duration::from_secs(60)).unwrap();
        assert_eq!(after.last().unwrap().close, 106.0);
    }

    #[test]
    fn a_tick_never_advances_a_different_segment_with_the_same_id() {
        // Regression: Dhan security id 13 is BOTH "NIFTY 50" on IDX_I and "ABB"
        // on NSE_EQ. A candle series must be keyed by (segment, id, tf), so an
        // ABB tick can never advance the NIFTY series.
        let m = MarketState::new();
        let nifty = vec![
            Candle { time: 86_400 + ist(9, 15), open: 22_900.0, high: 22_910.0, low: 22_890.0, close: 22_905.0, volume: 0.0 },
            Candle { time: 86_400 + ist(9, 16), open: 22_905.0, high: 22_920.0, low: 22_900.0, close: 22_915.0, volume: 0.0 },
            Candle { time: 86_400 + ist(9, 17), open: 22_915.0, high: 22_925.0, low: 22_910.0, close: 22_920.0, volume: 0.0 },
        ];
        m.seed_bars(13, "IDX_I", "1min", nifty.clone());
        // An ABB (NSE_EQ id 13) tick at a stock price must NOT touch NIFTY.
        m.patch_tick(13, "NSE_EQ", 6854.0, 86_400 + ist(9, 18));
        let n = m.live_bars_for(13, "IDX_I", "1min", Duration::from_secs(60)).unwrap();
        assert_eq!(n.last().unwrap().close, 22_920.0, "NIFTY must be untouched by an ABB tick");
        // A real IDX_I tick still advances the NIFTY series.
        m.patch_tick(13, "IDX_I", 22_930.0, 86_400 + ist(9, 18));
        let n = m.live_bars_for(13, "IDX_I", "1min", Duration::from_secs(60)).unwrap();
        assert_eq!(n.last().unwrap().close, 22_930.0);
        // Never full "NSE_EQ" series; the public API returns None.
        assert!(m.live_bars_for(13, "NSE_EQ", "1min", Duration::from_secs(60)).is_none());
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
