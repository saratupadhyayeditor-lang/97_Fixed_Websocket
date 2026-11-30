//! Price Action / Market Structure engine (independent tab).
//!
//! This is NOT a clone of the indicator-filter engines. It reads a chart the way
//! a discretionary price-action trader does and only trades a *scenario*:
//!
//!   context (higher-timeframe structure) -> location (order block / FVG /
//!   premium-discount) -> trigger (MSS / displacement / liquidity sweep) ->
//!   risk (structure invalidation + ATR) -> execution.
//!
//! Every signal is a weighted confluence score over INDEPENDENT factors
//! (structure, BOS/MSS, liquidity sweep, FVG, order block, premium/discount,
//! volume expansion, regime, EMA slope). It deliberately does not reuse the
//! `filter_gate` majority-vote logic of the other tabs.
//!
//! The engine is paper-only and keeps its own state file, its own positions and
//! its own routes (`/api/pa/*`). It never places a real broker order.

use axum::{
    extract::State,
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use algo_core::model::Candle;

use crate::broker::DhanState;

// ---------------------------------------------------------------------------
// State
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct PaState {
    inner: Arc<Mutex<Doc>>,
    dhan: DhanState,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
struct Doc {
    on: bool,
    settings: Settings,
    positions: Vec<Pos>,
    closed: Vec<Closed>,
    /// Per-factor hit-rate telemetry used to nudge confluence weights.
    factors: HashMap<String, FactorStat>,
    /// Learned factor weights (default 1.0, clamped 0.5..1.5).
    weights: HashMap<String, f64>,
    #[serde(skip)]
    signals: Vec<Value>,
    #[serde(skip)]
    logs: Vec<Value>,
    day: i64,
    day_pnl: f64,
    trades_day: i64,
    #[serde(skip)]
    last_scan: i64,
    #[serde(skip)]
    exit_requests: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct FactorStat {
    count: i64,
    wins: i64,
    pnl: f64,
}

impl Default for Doc {
    fn default() -> Self {
        Self {
            on: false,
            settings: Settings::default(),
            positions: Vec::new(),
            closed: Vec::new(),
            factors: HashMap::new(),
            weights: HashMap::new(),
            signals: Vec::new(),
            logs: Vec::new(),
            day: 0,
            day_pnl: 0.0,
            trades_day: 0,
            last_scan: 0,
            exit_requests: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
struct Settings {
    /// Signal timeframe for the price-action read.
    timeframe: String,
    /// Evaluate confluence on the live forming candle instead of the last
    /// completed bar. Responsive but can repaint intra-bar.
    use_forming: bool,
    /// Closed-bar confluence required to enter (0..100).
    min_confidence: f64,
    /// Target as a multiple of the structural risk.
    rr: f64,
    /// Premium stop for option legs, % of entry premium.
    option_sl_pct: f64,
    /// Lots per trade.
    lots: f64,
    /// Max simultaneous paper positions.
    max_open: i64,
    /// Max new trades per IST day.
    max_trades_day: i64,
    /// Stop trading for the day after this realised loss (% of the paper pool).
    daily_loss_pct: f64,
    /// Paper pool used for risk sizing / daily-loss gating.
    pool: f64,
    /// Universe toggles.
    indices: bool,
    commodities: bool,
    /// Optional explicit commodity names (empty = the built-in liquid set).
    commodity_names: Vec<String>,
    /// Scan cadence in seconds.
    scan_secs: i64,
    /// Trail after the first leg of profit.
    trail: bool,
    /// Session window (IST, HH:MM).
    session_start: String,
    session_end: String,
    /// Higher timeframe used for directional bias.
    htf: String,
    /// Hard-veto signals that fight the higher-timeframe bias.
    htf_required: bool,
    /// Risk per trade as % of the paper pool (drives position sizing).
    risk_per_trade_pct: f64,
    /// Max simultaneous positions inside one correlation group (index / commodity).
    max_open_per_group: i64,
    /// Max simultaneous positions on the same underlying (1 = strict dedupe).
    max_per_underlying: i64,
    /// Force-close everything at session end (intraday discipline).
    eod_exit: bool,
    /// Force-close a position after this many minutes.
    max_hold_min: i64,
    /// Skip option legs whose ATM IV is above this %.
    iv_max_pct: f64,
    /// On expiry day, halve size, raise the bar and stop taking new option legs after noon.
    expiry_guard: bool,
    /// Slippage modelled per side, in venue ticks.
    slippage_ticks: f64,
    /// Charge brokerage/exchange/STT/GST in the paper P&L and backtest.
    costs_on: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            timeframe: "5min".into(),
            use_forming: true,
            min_confidence: 68.0,
            rr: 2.0,
            option_sl_pct: 12.0,
            lots: 1.0,
            max_open: 3,
            max_trades_day: 20,
            daily_loss_pct: 3.0,
            pool: 1_000_000.0,
            indices: true,
            commodities: true,
            commodity_names: Vec::new(),
            scan_secs: 5,
            trail: true,
            session_start: "09:20".into(),
            session_end: "15:10".into(),
            htf: "15min".into(),
            htf_required: false,
            risk_per_trade_pct: 1.0,
            max_open_per_group: 2,
            max_per_underlying: 1,
            eod_exit: true,
            max_hold_min: 240,
            iv_max_pct: 45.0,
            expiry_guard: true,
            slippage_ticks: 1.0,
            costs_on: true,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Pos {
    id: String,
    underlying: String,
    #[serde(default)]
    prefix: String,
    kind: String, // "INDEX" | "COMMODITY"
    tradable: String, // "OPTION" | "FUTURE"
    security_id: i64,
    exchange: String,
    symbol: String,
    side: String, // BUY | SELL
    dir: i64,     // +1 long exposure, -1 short exposure (premium direction for options)
    #[serde(default)]
    bias: i64,    // underlying view: +1 bullish, -1 bearish
    option_type: String,
    qty: f64,
    lots: f64,
    lot_size: f64,
    entry: f64,
    ltp: f64,
    sl: f64,
    tp: f64,
    initial_risk: f64,
    atr: f64,
    be_done: bool,
    opened_at: i64,
    scenario: String,
    confidence: f64,
    reasons: Vec<String>,
    #[serde(default)]
    factors: Vec<String>,
    #[serde(default)]
    costs: f64,
    pnl: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Closed {
    id: String,
    underlying: String,
    kind: String,
    symbol: String,
    side: String,
    dir: i64,
    #[serde(default)]
    bias: i64,
    option_type: String,
    qty: f64,
    entry: f64,
    exit: f64,
    pnl: f64,
    reason: String,
    scenario: String,
    confidence: f64,
    #[serde(default)]
    factors: Vec<String>,
    #[serde(default)]
    costs: f64,
    opened_at: i64,
    closed_at: i64,
}

// ---------------------------------------------------------------------------
// Time helpers (IST)
// ---------------------------------------------------------------------------

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn ist_now() -> i64 {
    now_secs() + 19_800
}

fn ist_day() -> i64 {
    ist_now() / 86_400
}

fn ist_hm() -> (i64, i64) {
    let rem = ist_now() % 86_400;
    (rem / 3600, (rem % 3600) / 60)
}

fn ist_date() -> String {
    let days = ist_day();
    // civil_from_days (Howard Hinnant), epoch day -> Y-M-D.
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}-{m:02}-{d:02}")
}

fn hhmm_minutes(s: &str) -> i64 {
    let mut it = s.split(':');
    let h = it.next().and_then(|v| v.trim().parse::<i64>().ok()).unwrap_or(0);
    let m = it.next().and_then(|v| v.trim().parse::<i64>().ok()).unwrap_or(0);
    h * 60 + m
}

fn in_session(s: &Settings) -> bool {
    let (h, m) = ist_hm();
    let now = h * 60 + m;
    now >= hhmm_minutes(&s.session_start) && now <= hhmm_minutes(&s.session_end)
}

// ---------------------------------------------------------------------------
// Persistence
// ---------------------------------------------------------------------------

fn data_dir() -> PathBuf {
    std::env::var("ALGODHAN_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("data"))
}

fn state_path() -> PathBuf {
    data_dir().join("algodhan_pa_state.json")
}

fn load_doc() -> Doc {
    std::fs::read_to_string(state_path())
        .ok()
        .and_then(|s| serde_json::from_str::<Doc>(&s).ok())
        .unwrap_or_default()
}

fn save_doc(doc: &Doc) {
    let dir = data_dir();
    let _ = std::fs::create_dir_all(&dir);
    if let Ok(s) = serde_json::to_string_pretty(doc) {
        let _ = std::fs::write(state_path(), s);
    }
}

impl PaState {
    pub fn new(dhan: DhanState) -> Self {
        Self {
            inner: Arc::new(Mutex::new(load_doc())),
            dhan,
        }
    }

    fn log(&self, level: &str, msg: &str) {
        if let Ok(mut d) = self.inner.lock() {
            d.logs.push(json!({ "ts": now_secs(), "level": level, "msg": msg }));
            if d.logs.len() > 400 {
                let cut = d.logs.len() - 400;
                d.logs.drain(0..cut);
            }
            if level == "info" {
                tracing::info!("pa: {msg}");
            } else {
                tracing::warn!("pa: {msg}");
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Price / candle helpers
// ---------------------------------------------------------------------------

fn feed_ltp(dhan: &DhanState, sid: i64, exch: &str) -> f64 {
    if let Ok(q) = dhan.market.quotes.lock() {
        if let Some(v) = q.get(&crate::market::quote_key(sid, exch)) {
            if let Some(p) = v.get("ltp").and_then(|x| x.as_f64()) {
                if p > 0.0 {
                    return p;
                }
            }
        }
    }
    0.0
}

async fn ensure_ltp(dhan: &DhanState, sid: i64, exch: &str) -> f64 {
    let first = feed_ltp(dhan, sid, exch);
    if first > 0.0 {
        return first;
    }
    dhan.subscribe_options(&[(sid, exch.to_string())]).await;
    // The feed usually pushes the first tick within a couple of hundred ms. Poll
    // briefly (0.6s worst case) instead of stalling a fixed 1.5s before entry.
    // The warmer pre-subscribes the ATM window, so this normally hits cache.
    for _ in 0..6 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let p = feed_ltp(dhan, sid, exch);
        if p > 0.0 {
            return p;
        }
    }
    0.0
}

async fn candles_for(dhan: &DhanState, sid: i64, exch: &str, inst: &str, tf: &str) -> Vec<Candle> {
    if let Some(bars) = dhan
        .market
        .live_bars_for(sid, exch, tf, Duration::from_secs(900))
    {
        if bars.len() >= 40 {
            return bars;
        }
    }
    match dhan.fetch_candles(sid, exch, inst, tf).await {
        Ok(c) => {
            // Seed the live series so websocket ticks advance it and the next
            // scan - including a sub-second, tick-driven one - reads it from
            // memory instead of re-spending the single global REST data slot.
            if c.len() >= 3 {
                dhan.market.seed_bars(sid, exch, tf, c.clone());
            }
            c
        }
        Err(_) => Vec::new(),
    }
}

fn ema(vals: &[f64], period: usize) -> Option<f64> {
    if vals.len() < period || period == 0 {
        return None;
    }
    let k = 2.0 / (period as f64 + 1.0);
    let mut e = vals[vals.len() - period..].iter().sum::<f64>() / period as f64;
    for v in &vals[vals.len() - period + 1..] {
        e = v * k + e * (1.0 - k);
    }
    Some(e)
}

fn atr(bars: &[Candle], period: usize) -> f64 {
    if bars.len() < period + 1 || period == 0 {
        return 0.0;
    }
    let mut trs: Vec<f64> = Vec::new();
    for i in 1..bars.len() {
        let h = bars[i].high;
        let l = bars[i].low;
        let pc = bars[i - 1].close;
        trs.push((h - l).max((h - pc).abs()).max((l - pc).abs()));
    }
    let n = trs.len().min(period);
    trs[trs.len() - n..].iter().sum::<f64>() / n as f64
}

fn avg_vol(bars: &[Candle], period: usize) -> f64 {
    if bars.len() < period || period == 0 {
        return 0.0;
    }
    let n = bars.len();
    bars[n - period..].iter().map(|c| c.volume.max(0.0)).sum::<f64>() / period as f64
}

fn pivots(bars: &[Candle], kind: char, span: usize) -> Vec<(usize, f64)> {
    let mut out = Vec::new();
    if bars.len() < span * 2 + 1 {
        return out;
    }
    for i in span..bars.len() - span {
        let mut ok = true;
        for j in 1..=span {
            if kind == 'H' {
                if bars[i].high < bars[i - j].high || bars[i].high < bars[i + j].high {
                    ok = false;
                    break;
                }
            } else if bars[i].low > bars[i - j].low || bars[i].low > bars[i + j].low {
                ok = false;
                break;
            }
        }
        if ok {
            out.push((i, if kind == 'H' { bars[i].high } else { bars[i].low }));
        }
    }
    out
}

/// Collapse pivots that sit at the same level (equal highs/lows and flat tops
/// produce adjacent duplicates). Without this, the last two swing highs compare
/// equal and a clean HH/HL structure is never detected.
fn reduce_swings(pv: &[(usize, f64)], eps: f64, high: bool) -> Vec<(usize, f64)> {
    let mut out: Vec<(usize, f64)> = Vec::new();
    for &(i, v) in pv {
        if let Some(last) = out.last_mut() {
            if (last.1 - v).abs() <= eps {
                let more_extreme = if high { v > last.1 } else { v < last.1 };
                if more_extreme {
                    *last = (i, v);
                }
                continue;
            }
        }
        out.push((i, v));
    }
    out
}

// ---------------------------------------------------------------------------
// Costs, session context and backtest
// ---------------------------------------------------------------------------

/// Approximate price slippage per side, in venue ticks.
fn slip_price(tradable: &str, ticks: f64) -> f64 {
    let tick = if tradable == "OPTION" { 0.05 } else { 0.05 };
    (ticks.max(0.0) * tick).max(0.0)
}

/// Gross / cost / net P&L. `dir` is the exposure direction used for the gross
/// leg (+1 long premium/future, -1 short future). Costs are slippage on both
/// sides plus a flat turnover charge (brokerage + exchange + STT + GST + stamp,
/// blended): ~0.06% for options, ~0.02% for futures.
fn net_pnl(
    tradable: &str,
    dir: i64,
    entry: f64,
    exit: f64,
    qty: f64,
    slip: f64,
    costs_on: bool,
) -> (f64, f64, f64) {
    let gross = round2(dir as f64 * (exit - entry) * qty);
    if !costs_on {
        return (gross, 0.0, gross);
    }
    let slip_cost = slip * 2.0 * qty;
    let turnover = (entry + exit).abs() * qty;
    let rate = if tradable == "OPTION" { 0.0006 } else { 0.0002 };
    let fees = turnover * rate;
    let costs = round2(slip_cost + fees);
    (gross, costs, round2(gross - costs))
}

fn day_of(ts: i64) -> i64 {
    (ts + 19_800) / 86_400
}

fn hm_of(ts: i64) -> i64 {
    let rem = (ts + 19_800) % 86_400;
    rem / 60
}

fn tf_minutes(tf: &str) -> i64 {
    let t = tf.trim().to_lowercase();
    let num: String = t.chars().take_while(|c| c.is_ascii_digit()).collect();
    let n = num.parse::<i64>().unwrap_or(5).max(1);
    if t.contains("hour") {
        n * 60
    } else if t.contains("day") {
        375
    } else {
        n
    }
}

/// EMA(9)/EMA(21) bias over any series of closes.
fn htf_bias(bars: &[Candle]) -> i64 {
    if bars.len() < 25 {
        return 0;
    }
    let closes: Vec<f64> = bars.iter().map(|c| c.close).collect();
    let e9 = ema(&closes, 9).unwrap_or(0.0);
    let e21 = ema(&closes, 21).unwrap_or(0.0);
    let close = *closes.last().unwrap_or(&0.0);
    if e9 > e21 && close > e9 {
        1
    } else if e9 < e21 && close < e9 {
        -1
    } else {
        0
    }
}

/// Locally resample the primary bars into a higher timeframe.
fn resample_local(bars: &[Candle], factor: usize) -> Vec<Candle> {
    let factor = factor.max(2);
    let mut out = Vec::new();
    let mut i = 0;
    while i < bars.len() {
        let j = (i + factor).min(bars.len());
        let slice = &bars[i..j];
        let open = slice[0].open;
        let close = slice[slice.len() - 1].close;
        let high = slice.iter().fold(f64::MIN, |m, c| m.max(c.high));
        let low = slice.iter().fold(f64::MAX, |m, c| m.min(c.low));
        let volume = slice.iter().map(|c| c.volume.max(0.0)).sum();
        out.push(Candle { time: slice[0].time, open, high, low, close, volume });
        i = j;
    }
    out
}

/// Higher-timeframe direction implied by the primary series.
fn htf_dir_from(bars: &[Candle], primary_tf: &str, htf: &str) -> i64 {
    let p = tf_minutes(primary_tf).max(1);
    let h = tf_minutes(htf).max(p);
    let factor = (h / p).max(2) as usize;
    htf_bias(&resample_local(bars, factor))
}

/// Session VWAP for the most recent trading day present in the bars.
fn session_vwap(bars: &[Candle]) -> Option<f64> {
    if bars.is_empty() {
        return None;
    }
    let today = day_of(bars[bars.len() - 1].time);
    let mut pv = 0.0;
    let mut vv = 0.0;
    let mut tsum = 0.0;
    let mut n = 0;
    for c in bars.iter().rev() {
        if day_of(c.time) != today {
            break;
        }
        let tp = (c.high + c.low + c.close) / 3.0;
        pv += tp * c.volume.max(0.0);
        vv += c.volume.max(0.0);
        tsum += tp;
        n += 1;
    }
    if vv > 0.0 {
        Some(pv / vv)
    } else if n > 0 {
        Some(tsum / n as f64)
    } else {
        None
    }
}

/// Previous (completed) day's high/low from intraday bars.
fn prev_day_levels(bars: &[Candle]) -> (Option<f64>, Option<f64>) {
    if bars.is_empty() {
        return (None, None);
    }
    let today = day_of(bars[bars.len() - 1].time);
    let mut prev: Option<(i64, f64, f64)> = None;
    for c in bars {
        let d = day_of(c.time);
        if d >= today {
            continue;
        }
        match &mut prev {
            Some((pd, ph, pl)) if *pd == d => {
                *ph = ph.max(c.high);
                *pl = pl.min(c.low);
            }
            _ => prev = Some((d, c.high, c.low)),
        }
    }
    prev.map(|(_, h, l)| (Some(h), Some(l))).unwrap_or((None, None))
}

// --------------------------- Option context --------------------------------

#[derive(Clone, Debug, Default)]
struct OptCtx {
    expiry: String,
    strike: f64,
    sid: i64,
    symbol: String,
    lot: f64,
    oi: f64,
    vol: f64,
    iv: f64,
    pcr: f64,
    expiry_day: bool,
}

fn quote_metrics(mkt: &crate::market::MarketState, sid: i64, seg: &str) -> (f64, f64, f64) {
    if sid <= 0 {
        return (0.0, 0.0, 0.0);
    }
    if let Ok(g) = mkt.quotes.lock() {
        if let Some(q) = g.get(&crate::market::quote_key(sid, seg)) {
            let f = |k: &str| q.get(k).and_then(|v| v.as_f64()).unwrap_or(0.0);
            return (f("oi"), f("volume"), f("iv"));
        }
    }
    (0.0, 0.0, 0.0)
}

/// Pick the most liquid ATM-near strike for the requested side, plus chain
/// context (ATM OI/volume/IV and the near-strike PCR).
fn option_context(inst: &Inst, spot: f64, ot: &str, mkt: &crate::market::MarketState) -> Option<OptCtx> {
    let sc = crate::scrip::get()?;
    let seg = "NSE_FNO";
    let exch = sc.fno_exch(seg, &inst.prefix);
    let today = ist_date();
    let expiries = sc.expiries_for(&inst.prefix, exch)?;
    let expiry = expiries
        .iter()
        .find(|e| e.as_str() >= today.as_str())
        .cloned()
        .or_else(|| expiries.last().cloned())?;
    let expiry_day = expiry == today;
    let bucket = sc.bucket(exch, &inst.prefix, &expiry)?;

    let strikes: Vec<f64> = bucket.keys().map(|k| *k as f64 / 100.0).collect();
    if strikes.is_empty() {
        return None;
    }
    let atm = strikes
        .iter()
        .copied()
        .min_by(|a, b| (a - spot).abs().partial_cmp(&(b - spot).abs()).unwrap_or(std::cmp::Ordering::Equal))?;

    // Near-strike window for liquidity scoring and PCR.
    let window = (spot * 0.03).max(1.0);
    let mut ce_oi = 0.0;
    let mut pe_oi = 0.0;
    let mut best: Option<(f64, f64, i64, String, f64)> = None; // score, oi, sid, symbol, lot
    for k in strikes.iter().copied().filter(|k| (k - spot).abs() <= window) {
        let (ce_sid, ce_sym, lot) = match sc.resolve(&inst.prefix, &expiry, k, "CE", seg) {
            Some(r) => (r.security_id, r.trading_symbol, r.lot),
            None => continue,
        };
        let (pe_sid, _, _) = match sc.resolve(&inst.prefix, &expiry, k, "PE", seg) {
            Some(r) => (r.security_id, r.trading_symbol, r.lot),
            None => continue,
        };
        let (ce_oi_v, ce_vol, _) = quote_metrics(mkt, ce_sid, seg);
        let (pe_oi_v, pe_vol, _) = quote_metrics(mkt, pe_sid, seg);
        ce_oi += ce_oi_v;
        pe_oi += pe_oi_v;
        if ot == "CE" {
            let score = ce_oi_v + ce_vol * 0.1;
            if best.as_ref().map(|b| score > b.0).unwrap_or(true) {
                best = Some((score, ce_oi_v, ce_sid, ce_sym, lot));
            }
        } else {
            let score = pe_oi_v + pe_vol * 0.1;
            if best.as_ref().map(|b| score > b.0).unwrap_or(true) {
                best = Some((score, pe_oi_v, pe_sid, ce_sym.replace("CE", "PE"), lot));
            }
        }
    }

    // Fall back to nearest ATM if the feed is still cold (all scores zero).
    let (sid, symbol, lot, strike) = match best {
        Some((score, _, sid, sym, lot)) if score > 0.0 => {
            let strike = strikes
                .iter()
                .copied()
                .min_by(|a, b| {
                    let sa = if let Some(r) = sc.resolve(&inst.prefix, &expiry, *a, ot, seg) {
                        r.security_id
                    } else {
                        0
                    };
                    let sb = if let Some(r) = sc.resolve(&inst.prefix, &expiry, *b, ot, seg) {
                        r.security_id
                    } else {
                        0
                    };
                    let da = if sa == sid { 0.0 } else { (a - spot).abs() + 1e6 };
                    let db = if sb == sid { 0.0 } else { (b - spot).abs() + 1e6 };
                    da.partial_cmp(&db).unwrap_or(std::cmp::Ordering::Equal)
                })
                .unwrap_or(atm);
            (sid, sym, lot, strike)
        }
        _ => {
            let r = sc.resolve(&inst.prefix, &expiry, atm, ot, seg)?;
            (r.security_id, r.trading_symbol, r.lot, atm)
        }
    };
    let (oi, vol, iv) = quote_metrics(mkt, sid, seg);
    let pcr = if ce_oi > 0.0 { pe_oi / ce_oi } else { 0.0 };
    Some(OptCtx { expiry, strike, sid, symbol, lot, oi, vol, iv, pcr, expiry_day })
}

// ------------------------------- Backtest ----------------------------------

#[derive(Clone, Debug)]
struct BtTrade {
    scenario: String,
    dir: i64,
    entry: f64,
    exit: f64,
    gross: f64,
    costs: f64,
    net: f64,
    win: bool,
    opened: i64,
    closed: i64,
}

fn prev_level(map: &HashMap<i64, f64>, day: i64) -> Option<f64> {
    map.iter()
        .filter(|(d, _)| **d < day)
        .max_by_key(|(d, _)| **d)
        .map(|(_, v)| *v)
}

/// Event-driven walk-forward on the underlying. No option premiums are
/// simulated (no historical chain); this measures the raw directional edge with
/// the same structural stop/target and the configured cost model.
fn backtest_bars(bars: &[Candle], s: &Settings, weights: &HashMap<String, f64>) -> Vec<BtTrade> {
    let mut out = Vec::new();
    if bars.len() < 60 {
        return out;
    }
    let per_min = tf_minutes(&s.timeframe).max(1);
    let hold_bars = if s.max_hold_min > 0 {
        (s.max_hold_min / per_min).max(1) as usize
    } else {
        bars.len()
    };
    let mut day_hi: HashMap<i64, f64> = HashMap::new();
    let mut day_lo: HashMap<i64, f64> = HashMap::new();
    for c in bars {
        let d = day_of(c.time);
        let h = day_hi.entry(d).or_insert(c.high);
        *h = h.max(c.high);
        let l = day_lo.entry(d).or_insert(c.low);
        *l = l.min(c.low);
    }

    let session_end = hhmm_minutes(&s.session_end);
    let mut i = 45usize;
    while i + 1 < bars.len() {
        let ctx = AnalyzeCtx {
            rr: s.rr,
            min_conf: s.min_confidence,
            use_forming: false,
            htf_dir: htf_dir_from(&bars[..=i], &s.timeframe, &s.htf),
            vwap: session_vwap(&bars[..=i]),
            pdh: prev_level(&day_hi, day_of(bars[i].time)),
            pdl: prev_level(&day_lo, day_of(bars[i].time)),
            htf_required: s.htf_required,
            weights: weights.clone(),
        };
        if let Some(setup) = analyze_ctx(&bars[..=i], &ctx) {
            let dir = setup.dir;
            // Enter on the next bar's open; shift the structural levels with it.
            let shift = bars[i + 1].open - setup.entry;
            let entry = bars[i + 1].open;
            let stop = setup.stop + shift;
            let target = setup.target + shift;
            let open_day = day_of(bars[i + 1].time);
            let slip = slip_price("FUTURE", s.slippage_ticks);
            let mut exit_price: Option<f64> = None;
            let mut closed_t = bars[i + 1].time;
            let end = (i + 1 + hold_bars).min(bars.len());
            for j in i + 1..end {
                let c = &bars[j];
                closed_t = c.time;
                let hit_stop = if dir > 0 { c.low <= stop } else { c.high >= stop };
                let hit_tp = if dir > 0 { c.high >= target } else { c.low <= target };
                let eod = s.eod_exit
                    && (day_of(c.time) != open_day || hm_of(c.time) >= session_end);
                // Conservative: assume the stop is touched before the target on
                // an ambiguous bar.
                if hit_stop {
                    exit_price = Some(stop);
                    break;
                }
                if hit_tp {
                    exit_price = Some(target);
                    break;
                }
                if eod {
                    exit_price = Some(c.close);
                    break;
                }
            }
            if exit_price.is_none() {
                let j = end.saturating_sub(1).max(i + 1);
                exit_price = Some(bars[j].close);
                closed_t = bars[j].time;
            }
            let ex = exit_price.unwrap_or(entry);
            let (gross, costs, net) = net_pnl("FUTURE", dir, entry, ex, 1.0, slip, s.costs_on);
            out.push(BtTrade {
                scenario: setup.scenario,
                dir,
                entry: round2(entry),
                exit: round2(ex),
                gross,
                costs,
                net,
                win: net > 0.0,
                opened: bars[i + 1].time,
                closed: closed_t,
            });
            i += 3;
        } else {
            i += 3;
        }
    }
    out
}

fn bt_summary(trades: &[BtTrade]) -> Value {
    let n = trades.len() as f64;
    let wins = trades.iter().filter(|t| t.win).count() as f64;
    let gross: f64 = trades.iter().map(|t| t.gross).sum();
    let costs: f64 = trades.iter().map(|t| t.costs).sum();
    let net: f64 = trades.iter().map(|t| t.net).sum();
    let win_pnls: Vec<f64> = trades.iter().filter(|t| t.win).map(|t| t.net).collect();
    let loss_pnls: Vec<f64> = trades.iter().filter(|t| !t.win).map(|t| t.net).collect();
    let avg_win = if win_pnls.is_empty() { 0.0 } else { win_pnls.iter().sum::<f64>() / win_pnls.len() as f64 };
    let avg_loss = if loss_pnls.is_empty() { 0.0 } else { loss_pnls.iter().sum::<f64>() / loss_pnls.len() as f64 };
    let profit_factor = if loss_pnls.is_empty() {
        if win_pnls.is_empty() { 0.0 } else { 99.0 }
    } else {
        win_pnls.iter().sum::<f64>() / loss_pnls.iter().sum::<f64>().abs()
    };
    let mut eq: f64 = 0.0;
    let mut peak: f64 = 0.0;
    let mut max_dd: f64 = 0.0;
    for t in trades {
        eq += t.net;
        peak = peak.max(eq);
        max_dd = max_dd.max(peak - eq);
    }
    let mut by_scen: HashMap<String, (i64, i64, f64)> = HashMap::new();
    for t in trades {
        let e = by_scen.entry(t.scenario.clone()).or_insert((0, 0, 0.0));
        e.0 += 1;
        if t.win {
            e.1 += 1;
        }
        e.2 += t.net;
    }
    let mut scen: Vec<Value> = by_scen
        .into_iter()
        .map(|(k, (c, w, p))| {
            json!({
                "scenario": k, "trades": c, "wins": w,
                "winRate": if c > 0 { (w as f64 * 10000.0 / c as f64).round() / 100.0 } else { 0.0 },
                "net": round2(p),
            })
        })
        .collect();
    scen.sort_by(|a, b| {
        b.get("net").and_then(|v| v.as_f64()).unwrap_or(0.0)
            .partial_cmp(&a.get("net").and_then(|v| v.as_f64()).unwrap_or(0.0))
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    json!({
        "trades": trades.len(),
        "wins": wins as i64,
        "winRate": if n > 0.0 { (wins * 100.0 / n).round() } else { 0.0 },
        "grossPnl": round2(gross),
        "costs": round2(costs),
        "netPnl": round2(net),
        "avgWin": round2(avg_win),
        "avgLoss": round2(avg_loss),
        "expectancy": if n > 0.0 { round2(net / n) } else { 0.0 },
        "profitFactor": (profit_factor * 100.0).round() / 100.0,
        "maxDrawdown": round2(max_dd),
        "byScenario": scen,
    })
}

// ---------------------------------------------------------------------------
// The price-action model
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct Setup {
    dir: i64,
    score: f64,
    scenario: String,
    entry: f64,
    stop: f64,
    target: f64,
    atr: f64,
    reasons: Vec<String>,
    factors: Vec<String>,
}

/// Extra market context that sharpens the raw 5-min read.
#[derive(Clone, Default)]
struct AnalyzeCtx {
    rr: f64,
    min_conf: f64,
    /// Use the live forming candle instead of dropping it.
    use_forming: bool,
    /// Higher-timeframe bias: +1 bullish, -1 bearish, 0 unknown/flat.
    htf_dir: i64,
    vwap: Option<f64>,
    pdh: Option<f64>,
    pdl: Option<f64>,
    htf_required: bool,
    weights: HashMap<String, f64>,
}

impl AnalyzeCtx {
    fn simple(rr: f64, min_conf: f64) -> Self {
        Self { rr, min_conf, use_forming: false, htf_dir: 0, vwap: None, pdh: None, pdl: None, htf_required: false, weights: HashMap::new() }
    }
}

/// Analyse CLOSED bars only; the caller drops the forming bar. Returns the best
/// scenario when the confluence score clears the caller's threshold.
fn analyze(bars_in: &[Candle], rr: f64, min_conf: f64) -> Option<Setup> {
    analyze_ctx(bars_in, &AnalyzeCtx::simple(rr, min_conf))
}

fn analyze_ctx(bars_in: &[Candle], ctx: &AnalyzeCtx) -> Option<Setup> {
    if bars_in.len() < 45 {
        return None;
    }
    // Normally drop the forming bar so a signal never repaints. When the
    // operator wants intra-bar response, keep it and act on live values.
    let bars = if ctx.use_forming {
        bars_in
    } else {
        &bars_in[..bars_in.len() - 1]
    };
    let n = bars.len();
    let close = bars[n - 1].close;
    let a = atr(bars, 14);
    if a <= 0.0 || close <= 0.0 {
        return None;
    }

    let highs = reduce_swings(&pivots(bars, 'H', 2), 0.1 * a, true);
    let lows = reduce_swings(&pivots(bars, 'L', 2), 0.1 * a, false);

    // Higher-high / higher-low structure from the last confirmed swings.
    let sh: Vec<f64> = highs.iter().rev().take(3).map(|x| x.1).collect();
    let sl: Vec<f64> = lows.iter().rev().take(3).map(|x| x.1).collect();
    let mut structure_up = false;
    let mut structure_down = false;
    if sh.len() >= 2 && sl.len() >= 2 {
        structure_up = sh[0] > sh[1] && sl[0] > sl[1];
        structure_down = sh[0] < sh[1] && sl[0] < sl[1];
    }
    let last_swing_high = highs.iter().rev().find(|(i, _)| *i + 2 < n).map(|x| x.1);
    let last_swing_low = lows.iter().rev().find(|(i, _)| *i + 2 < n).map(|x| x.1);

    // BOS: a close beyond the most recent opposite swing.
    let bos_up = last_swing_high.map(|h| close > h).unwrap_or(false);
    let bos_down = last_swing_low.map(|l| close < l).unwrap_or(false);

    // Displacement candle (institutional move) in the last 4 closed bars.
    let mut disp_up = false;
    let mut disp_down = false;
    for c in bars[n.saturating_sub(4)..].iter() {
        let range = c.high - c.low;
        if range > 1.35 * a {
            if c.close > c.open && c.close > (c.high + c.low) / 2.0 {
                disp_up = true;
            }
            if c.close < c.open && c.close < (c.high + c.low) / 2.0 {
                disp_down = true;
            }
        }
    }

    // Fair Value Gap: 3-bar imbalance, most recent first.
    let mut fvg_bull: Option<(f64, f64)> = None;
    let mut fvg_bear: Option<(f64, f64)> = None;
    for i in (2..n).rev() {
        if fvg_bull.is_none() && bars[i].low > bars[i - 2].high {
            fvg_bull = Some((bars[i - 2].high, bars[i].low));
        }
        if fvg_bear.is_none() && bars[i].high < bars[i - 2].low {
            fvg_bear = Some((bars[i].high, bars[i - 2].low));
        }
        if fvg_bull.is_some() && fvg_bear.is_some() {
            break;
        }
    }
    let near = |lo: f64, hi: f64| close >= lo - 0.35 * a && close <= hi + 0.35 * a;
    let fvg_bull_near = fvg_bull.map(|(lo, hi)| near(lo, hi)).unwrap_or(false);
    let fvg_bear_near = fvg_bear.map(|(lo, hi)| near(lo, hi)).unwrap_or(false);

    // Order block: the last opposite candle before a displacement leg.
    let mut ob_bull: Option<(f64, f64)> = None;
    let mut ob_bear: Option<(f64, f64)> = None;
    for i in (1..n).rev() {
        if ob_bull.is_none() && disp_up && bars[i].close < bars[i].open {
            ob_bull = Some((bars[i].low, bars[i].high));
        }
        if ob_bear.is_none() && disp_down && bars[i].close > bars[i].open {
            ob_bear = Some((bars[i].low, bars[i].high));
        }
        if ob_bull.is_some() && ob_bear.is_some() {
            break;
        }
    }
    let ob_bull_near = ob_bull.map(|(lo, hi)| near(lo, hi)).unwrap_or(false);
    let ob_bear_near = ob_bear.map(|(lo, hi)| near(lo, hi)).unwrap_or(false);

    // Liquidity sweep: a wick through a prior swing that closes back inside.
    let mut sweep_low = false;
    let mut sweep_high = false;
    for i in n.saturating_sub(3)..n {
        if let Some(l) = last_swing_low {
            if bars[i].low < l && bars[i].close > l {
                sweep_low = true;
            }
        }
        if let Some(h) = last_swing_high {
            if bars[i].high > h && bars[i].close < h {
                sweep_high = true;
            }
        }
    }

    // Premium/discount inside the recent range.
    let look = n.min(30);
    let hi = bars[n - look..].iter().fold(f64::MIN, |m, c| m.max(c.high));
    let lo = bars[n - look..].iter().fold(f64::MAX, |m, c| m.min(c.low));
    let eq = if hi > lo { (close - lo) / (hi - lo) } else { 0.5 };
    let discount = eq <= 0.45;
    let premium = eq >= 0.55;

    // Regime + volume.
    let closes: Vec<f64> = bars.iter().map(|c| c.close).collect();
    let e9 = ema(&closes, 9).unwrap_or(close);
    let e21 = ema(&closes, 21).unwrap_or(close);
    let trend = (e9 - e21).abs() / a;
    let ema_up = e9 > e21;
    let ema_down = e9 < e21;
    let regime_trend = trend >= 0.45;
    let vol = avg_vol(bars, 20);
    let vol_ratio = if vol > 0.0 { bars[n - 1].volume / vol } else { 1.0 };
    let vol_exp = vol_ratio >= 1.35;

    // --- Confluence score per side (weighted, capped at 100). ---
    let mut bull = 0.0;
    let mut bear = 0.0;
    let mut bull_r: Vec<String> = Vec::new();
    let mut bear_r: Vec<String> = Vec::new();
    let mut bull_f: Vec<String> = Vec::new();
    let mut bear_f: Vec<String> = Vec::new();
    let add = |side: &mut f64,
                   reasons: &mut Vec<String>,
                   factors: &mut Vec<String>,
                   key: &str,
                   pts: f64,
                   why: &str| {
        let w = ctx.weights.get(key).copied().unwrap_or(1.0).clamp(0.5, 1.5);
        *side += pts * w;
        reasons.push(why.to_string());
        if !factors.iter().any(|k| k == key) {
            factors.push(key.to_string());
        }
    };

    if structure_up {
        add(&mut bull, &mut bull_r, &mut bull_f, "structure", 22.0, "HH/HL structure");
    }
    if structure_down {
        add(&mut bear, &mut bear_r, &mut bear_f, "structure", 22.0, "LH/LL structure");
    }
    if bos_up && (disp_up || structure_up) {
        add(&mut bull, &mut bull_r, &mut bull_f, "bos", 16.0, "bullish BOS + displacement");
    }
    if bos_down && (disp_down || structure_down) {
        add(&mut bear, &mut bear_r, &mut bear_f, "bos", 16.0, "bearish BOS + displacement");
    }
    if sweep_low {
        add(&mut bull, &mut bull_r, &mut bull_f, "sweep", 14.0, "liquidity sweep of lows");
    }
    if sweep_high {
        add(&mut bear, &mut bear_r, &mut bear_f, "sweep", 14.0, "liquidity sweep of highs");
    }
    if fvg_bull_near {
        add(&mut bull, &mut bull_r, &mut bull_f, "fvg", 12.0, "price at bullish FVG");
    }
    if fvg_bear_near {
        add(&mut bear, &mut bear_r, &mut bear_f, "fvg", 12.0, "price at bearish FVG");
    }
    if ob_bull_near {
        add(&mut bull, &mut bull_r, &mut bull_f, "ob", 10.0, "demand order block");
    }
    if ob_bear_near {
        add(&mut bear, &mut bear_r, &mut bear_f, "ob", 10.0, "supply order block");
    }
    if discount {
        add(&mut bull, &mut bull_r, &mut bull_f, "location", 8.0, "discount zone");
    }
    if premium {
        add(&mut bear, &mut bear_r, &mut bear_f, "location", 8.0, "premium zone");
    }
    if regime_trend && ema_up {
        add(&mut bull, &mut bull_r, &mut bull_f, "regime", 8.0, "trending regime (up)");
    }
    if regime_trend && ema_down {
        add(&mut bear, &mut bear_r, &mut bear_f, "regime", 8.0, "trending regime (down)");
    }
    if vol_exp {
        if bars[n - 1].close >= bars[n - 1].open {
            add(&mut bull, &mut bull_r, &mut bull_f, "volume", 6.0, "volume expansion");
        } else {
            add(&mut bear, &mut bear_r, &mut bear_f, "volume", 6.0, "volume expansion");
        }
    }

    // --- Context factors: HTF bias, VWAP and prior-day levels. ---
    if ctx.htf_dir > 0 {
        add(&mut bull, &mut bull_r, &mut bull_f, "htf", 10.0, "HTF bullish bias");
    } else if ctx.htf_dir < 0 {
        add(&mut bear, &mut bear_r, &mut bear_f, "htf", 10.0, "HTF bearish bias");
    }
    if let Some(v) = ctx.vwap {
        if close > v {
            add(&mut bull, &mut bull_r, &mut bull_f, "vwap", 6.0, "above VWAP");
        } else if close < v {
            add(&mut bear, &mut bear_r, &mut bear_f, "vwap", 6.0, "below VWAP");
        }
    }
    if let Some(p) = ctx.pdh {
        if close > p {
            add(&mut bull, &mut bull_r, &mut bull_f, "level", 8.0, "PDH breakout");
        } else if close > p - 0.3 * a {
            add(&mut bull, &mut bull_r, &mut bull_f, "level", 4.0, "testing PDH");
        }
    }
    if let Some(p) = ctx.pdl {
        if close < p {
            add(&mut bear, &mut bear_r, &mut bear_f, "level", 8.0, "PDL breakdown");
        } else if close < p + 0.3 * a {
            add(&mut bear, &mut bear_r, &mut bear_f, "level", 4.0, "testing PDL");
        }
    }

    let (dir, mut score, mut reasons, factors) = if bull > bear {
        (1i64, bull, bull_r, bull_f)
    } else if bear > bull {
        (-1i64, bear, bear_r, bear_f)
    } else {
        return None;
    };

    // Hard HTF veto: only when the operator asks for strict alignment.
    if ctx.htf_required && ctx.htf_dir != 0 && dir != ctx.htf_dir {
        return None;
    }

    score = score.min(100.0);
    if score < ctx.min_conf {
        return None;
    }

    // Structural invalidation + target. Prefer the most recent confirmed swing
    // (the level a structure trader would actually risk against) over the whole
    // 30-bar extreme, which would make the stop excessively wide in a trend.
    let swing_stop = if dir > 0 {
        last_swing_low.unwrap_or(lo)
    } else {
        last_swing_high.unwrap_or(hi)
    };
    let poi_stop = if dir > 0 {
        ob_bull.map(|x| x.0).or(fvg_bull.map(|x| x.0)).unwrap_or(swing_stop)
    } else {
        ob_bear.map(|x| x.1).or(fvg_bear.map(|x| x.1)).unwrap_or(swing_stop)
    };
    let mut stop = if dir > 0 {
        swing_stop.min(poi_stop) - 0.25 * a
    } else {
        swing_stop.max(poi_stop) + 0.25 * a
    };
    // Fallback when the level is on the wrong side of price.
    if (dir > 0 && stop >= close) || (dir < 0 && stop <= close) {
        stop = close - dir as f64 * 0.9 * a;
    }
    // If the structural level is still too far (>5% of price), fall back to a
    // volatility stop so the setup stays risk-defined instead of being dropped.
    if (close - stop).abs() / close > 0.05 {
        stop = close - dir as f64 * 2.0 * a;
    }
    let risk = (close - stop).abs();
    if risk <= 0.0 || risk / close > 0.06 || risk / close < 0.0015 {
        return None;
    }
    let target = close + dir as f64 * ctx.rr * risk;
    if ctx.rr <= 0.0 {
        return None;
    }

    let scenario = if dir > 0 {
        if sweep_low {
            "Sweep Reversal Long"
        } else if fvg_bull_near {
            "FVG Continuation Long"
        } else if ob_bull_near {
            "OB Trend Pullback Long"
        } else {
            "BOS Momentum Long"
        }
    } else if sweep_high {
        "Sweep Reversal Short"
    } else if fvg_bear_near {
        "FVG Continuation Short"
    } else if ob_bear_near {
        "OB Trend Pullback Short"
    } else {
        "BOS Momentum Short"
    };
    reasons.truncate(6);
    Some(Setup {
        dir,
        score,
        scenario: scenario.to_string(),
        entry: close,
        stop,
        target,
        atr: a,
        reasons,
        factors,
    })
}

// ---------------------------------------------------------------------------
// Universe + contract mapping
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct Inst {
    name: String,
    prefix: String,
    segment: String, // spot/future segment
    inst_type: String,
    sid: i64,
    kind: String, // INDEX | COMMODITY
    lot: f64,
    symbol: String,
    exch: String,
}

fn index_universe() -> Vec<Inst> {
    let list: [(i64, &str, &str); 4] = [
        (13, "NIFTY 50", "NIFTY"),
        (25, "BANK NIFTY", "BANKNIFTY"),
        (27, "FINNIFTY", "FINNIFTY"),
        (51, "SENSEX", "SENSEX"),
    ];
    list.iter()
        .map(|(sid, name, prefix)| Inst {
            name: name.to_string(),
            prefix: prefix.to_string(),
            segment: "IDX_I".into(),
            inst_type: "INDEX".into(),
            sid: *sid,
            kind: "INDEX".into(),
            lot: 1.0,
            symbol: name.replace(' ', ""),
            exch: "IDX_I".into(),
        })
        .collect()
}

fn commodity_universe(settings: &Settings) -> Vec<Inst> {
    let wanted: Vec<String> = if settings.commodity_names.is_empty() {
        vec![
            "CRUDEOIL".into(),
            "NATURALGAS".into(),
            "GOLD".into(),
            "SILVER".into(),
            "COPPER".into(),
        ]
    } else {
        settings
            .commodity_names
            .iter()
            .map(|s| s.trim().to_uppercase())
            .filter(|s| !s.is_empty())
            .collect()
    };
    let mut out = Vec::new();
    for c in crate::market::commodity_rows() {
        let name = c.name.trim().to_uppercase();
        if wanted.iter().any(|w| *w == name) {
            out.push(Inst {
                prefix: name.clone(),
                name,
                segment: "MCX_COMM".into(),
                inst_type: "FUTCOM".into(),
                sid: c.security_id,
                kind: "COMMODITY".into(),
                lot: c.lot.max(1.0),
                symbol: c.trading_symbol.clone(),
                exch: "MCX_COMM".into(),
            });
        }
    }
    // Cap so one pass stays within the data budget.
    out.truncate(6);
    out
}

/// Nearest ATM option for an index. Returns `(security_id, symbol, lot, expiry)`.
fn atm_option(prefix: &str, segment: &str, spot: f64, ot: &str) -> Option<(i64, String, f64, String)> {
    let sc = crate::scrip::get()?;
    let exch = sc.fno_exch(segment, prefix);
    let today = ist_date();
    let expiries = sc.expiries_for(prefix, exch)?;
    let expiry = expiries
        .iter()
        .find(|e| e.as_str() >= today.as_str())
        .cloned()
        .or_else(|| expiries.last().cloned())?;
    let bucket = sc.bucket(exch, prefix, &expiry)?;
    let mut best: Option<f64> = None;
    let mut best_d = f64::MAX;
    for k in bucket.keys() {
        let strike = *k as f64 / 100.0;
        let d = (strike - spot).abs();
        if d < best_d {
            best_d = d;
            best = Some(strike);
        }
    }
    let strike = best?;
    let r = sc.resolve(prefix, &expiry, strike, ot, segment)?;
    Some((r.security_id, r.trading_symbol, r.lot, expiry))
}

// ---------------------------------------------------------------------------
// Snapshot / handlers
// ---------------------------------------------------------------------------

fn stats(doc: &Doc) -> Value {
    let trades = doc.closed.len() as i64;
    let wins = doc.closed.iter().filter(|c| c.pnl > 0.0).count() as i64;
    let net: f64 = doc.closed.iter().map(|c| c.pnl).sum();
    let open: f64 = doc.positions.iter().map(|p| p.pnl).sum();
    let wr = if trades > 0 { wins as f64 * 100.0 / trades as f64 } else { 0.0 };
    json!({
        "trades": trades,
        "wins": wins,
        "winRate": (wr * 100.0).round() / 100.0,
        "netPnl": (net * 100.0).round() / 100.0,
        "openPnl": (open * 100.0).round() / 100.0,
        "dayPnl": (doc.day_pnl * 100.0).round() / 100.0,
        "tradesToday": doc.trades_day,
        "pool": doc.settings.pool,
    })
}

fn universe_rows(doc: &Doc) -> Vec<Value> {
    let mut out = Vec::new();
    if doc.settings.indices {
        for i in index_universe() {
            out.push(json!({
                "name": i.name, "kind": "INDEX", "prefix": i.prefix,
                "tradable": "ATM option (CE/PE)", "securityId": i.sid, "exchange": i.exch,
            }));
        }
    }
    if doc.settings.commodities {
        for i in commodity_universe(&doc.settings) {
            out.push(json!({
                "name": i.name, "kind": "COMMODITY", "prefix": i.prefix,
                "tradable": "Near-month future", "securityId": i.sid, "exchange": i.exch,
            }));
        }
    }
    out
}

async fn snapshot(State(st): State<PaState>) -> impl IntoResponse {
    let (doc_snapshot, universe) = {
        let Ok(d) = st.inner.lock() else {
            return Json(json!({ "ok": false }));
        };
        // Trading tab: current IST session only. The stored ledger is kept in
        // full so stats/telemetry never lose the older closes.
        let session_start = ist_day() * 86_400 - 19_800;
        (
            json!({
                "on": d.on,
                "settings": d.settings,
                "positions": d.positions,
                "closed": d.closed.iter().rev().filter(|c| c.closed_at >= session_start).take(100).collect::<Vec<_>>(),
                "signals": d.signals,
                "logs": d.logs.iter().rev().take(120).collect::<Vec<_>>(),
                "stats": stats(&d),
                "factors": d.factors,
                "weights": d.weights,
                "day": d.day,
                "lastScan": d.last_scan,
            }),
            universe_rows(&d),
        )
    };
    let mut body = doc_snapshot;
    if let Some(o) = body.as_object_mut() {
        o.insert("ok".into(), json!(true));
        o.insert("universe".into(), json!(universe));
        o.insert("engine".into(), json!("price-action"));
    }
    Json(body)
}

async fn toggle(State(st): State<PaState>, Json(v): Json<Value>) -> impl IntoResponse {
    let on = v.get("on").and_then(|x| x.as_bool());
    let mut msg = String::new();
    if let Ok(mut d) = st.inner.lock() {
        if let Some(on) = on {
            d.on = on;
            msg = if on { "engine ON".into() } else { "engine OFF".into() };
        }
        save_doc(&d);
    }
    st.log("info", &msg);
    Json(json!({ "ok": true, "on": on }))
}

async fn settings_post(State(st): State<PaState>, Json(mut v): Json<Value>) -> impl IntoResponse {
    // Accept both naming styles: the JSON snapshot uses snake_case, older
    // clients may still post camelCase. Normalise camelCase -> snake_case.
    if let Some(o) = v.as_object_mut() {
        let pairs = [
            ("minConfidence", "min_confidence"),
            ("optionSlPct", "option_sl_pct"),
            ("maxOpen", "max_open"),
            ("maxTradesDay", "max_trades_day"),
            ("dailyLossPct", "daily_loss_pct"),
            ("scanSecs", "scan_secs"),
            ("sessionStart", "session_start"),
            ("sessionEnd", "session_end"),
            ("htfRequired", "htf_required"),
            ("riskPerTradePct", "risk_per_trade_pct"),
            ("maxOpenPerGroup", "max_open_per_group"),
            ("maxPerUnderlying", "max_per_underlying"),
            ("eodExit", "eod_exit"),
            ("maxHoldMin", "max_hold_min"),
            ("ivMaxPct", "iv_max_pct"),
            ("expiryGuard", "expiry_guard"),
            ("slippageTicks", "slippage_ticks"),
            ("costsOn", "costs_on"),
            ("commodityNames", "commodity_names"),
        ];
        for (camel, snake) in pairs {
            if !o.contains_key(snake) {
                if let Some(val) = o.get(camel).cloned() {
                    o.insert(snake.to_string(), val);
                }
            }
        }
    }
    if let Ok(mut d) = st.inner.lock() {
        let s = &mut d.settings;
        if let Some(x) = v.get("timeframe").and_then(|x| x.as_str()) {
            s.timeframe = x.to_string();
        }
        if let Some(x) = v.get("use_forming").and_then(|x| x.as_bool()) {
            s.use_forming = x;
        }
        if let Some(x) = v.get("min_confidence").and_then(|x| x.as_f64()) {
            s.min_confidence = x.clamp(40.0, 100.0);
        }
        if let Some(x) = v.get("rr").and_then(|x| x.as_f64()) {
            s.rr = x.clamp(0.5, 10.0);
        }
        if let Some(x) = v.get("option_sl_pct").and_then(|x| x.as_f64()) {
            s.option_sl_pct = x.clamp(2.0, 50.0);
        }
        if let Some(x) = v.get("lots").and_then(|x| x.as_f64()) {
            s.lots = x.max(0.01);
        }
        if let Some(x) = v.get("max_open").and_then(|x| x.as_i64()) {
            s.max_open = x.clamp(1, 20);
        }
        if let Some(x) = v.get("max_trades_day").and_then(|x| x.as_i64()) {
            s.max_trades_day = x.clamp(1, 500);
        }
        if let Some(x) = v.get("daily_loss_pct").and_then(|x| x.as_f64()) {
            s.daily_loss_pct = x.clamp(0.5, 50.0);
        }
        if let Some(x) = v.get("pool").and_then(|x| x.as_f64()) {
            s.pool = x.max(1000.0);
        }
        if let Some(x) = v.get("indices").and_then(|x| x.as_bool()) {
            s.indices = x;
        }
        if let Some(x) = v.get("commodities").and_then(|x| x.as_bool()) {
            s.commodities = x;
        }
        if let Some(x) = v.get("scan_secs").and_then(|x| x.as_i64()) {
            s.scan_secs = x.clamp(1, 3600);
        }
        if let Some(x) = v.get("trail").and_then(|x| x.as_bool()) {
            s.trail = x;
        }
        if let Some(x) = v.get("session_start").and_then(|x| x.as_str()) {
            s.session_start = x.to_string();
        }
        if let Some(x) = v.get("session_end").and_then(|x| x.as_str()) {
            s.session_end = x.to_string();
        }
        if let Some(x) = v.get("htf").and_then(|x| x.as_str()) {
            s.htf = x.to_string();
        }
        if let Some(x) = v.get("htf_required").and_then(|x| x.as_bool()) {
            s.htf_required = x;
        }
        if let Some(x) = v.get("risk_per_trade_pct").and_then(|x| x.as_f64()) {
            s.risk_per_trade_pct = x.clamp(0.0, 10.0);
        }
        if let Some(x) = v.get("max_open_per_group").and_then(|x| x.as_i64()) {
            s.max_open_per_group = x.clamp(1, 20);
        }
        if let Some(x) = v.get("max_per_underlying").and_then(|x| x.as_i64()) {
            s.max_per_underlying = x.clamp(1, 10);
        }
        if let Some(x) = v.get("eod_exit").and_then(|x| x.as_bool()) {
            s.eod_exit = x;
        }
        if let Some(x) = v.get("max_hold_min").and_then(|x| x.as_i64()) {
            s.max_hold_min = x.clamp(1, 600);
        }
        if let Some(x) = v.get("iv_max_pct").and_then(|x| x.as_f64()) {
            s.iv_max_pct = x.clamp(5.0, 200.0);
        }
        if let Some(x) = v.get("expiry_guard").and_then(|x| x.as_bool()) {
            s.expiry_guard = x;
        }
        if let Some(x) = v.get("slippage_ticks").and_then(|x| x.as_f64()) {
            s.slippage_ticks = x.clamp(0.0, 10.0);
        }
        if let Some(x) = v.get("costs_on").and_then(|x| x.as_bool()) {
            s.costs_on = x;
        }
        if let Some(arr) = v.get("commodity_names").and_then(|x| x.as_array()) {
            s.commodity_names = arr
                .iter()
                .filter_map(|x| x.as_str().map(|s| s.to_string()))
                .collect();
        }
        save_doc(&d);
        Json(json!({ "ok": true, "settings": d.settings }))
    } else {
        Json(json!({ "ok": false }))
    }
}

async fn scan_now(State(st): State<PaState>) -> impl IntoResponse {
    if let Ok(mut d) = st.inner.lock() {
        d.last_scan = 0;
    }
    Json(json!({ "ok": true }))
}

async fn exit_pos(State(st): State<PaState>, Json(v): Json<Value>) -> impl IntoResponse {
    let id = v.get("id").and_then(|x| x.as_str()).unwrap_or("").to_string();
    if let Ok(mut d) = st.inner.lock() {
        if !d.exit_requests.contains(&id) {
            d.exit_requests.push(id);
        }
    }
    Json(json!({ "ok": true }))
}

async fn reset(State(st): State<PaState>) -> impl IntoResponse {
    if let Ok(mut d) = st.inner.lock() {
        d.positions.clear();
        d.closed.clear();
        d.signals.clear();
        d.day_pnl = 0.0;
        d.trades_day = 0;
        d.exit_requests.clear();
        save_doc(&d);
    }
    st.log("warn", "paper book reset");
    Json(json!({ "ok": true }))
}

async fn backtest(State(st): State<PaState>, Json(v): Json<Value>) -> impl IntoResponse {
    let mut s = {
        let Ok(d) = st.inner.lock() else {
            return Json(json!({ "ok": false }));
        };
        d.settings.clone()
    };
    if let Some(x) = v.get("timeframe").and_then(|x| x.as_str()) {
        s.timeframe = x.to_string();
    }
    if let Some(x) = v.get("htf").and_then(|x| x.as_str()) {
        s.htf = x.to_string();
    }
    let weights = {
        let Ok(d) = st.inner.lock() else {
            return Json(json!({ "ok": false }));
        };
        d.weights.clone()
    };
    if s.indices == false && s.commodities == false {
        return Json(json!({ "ok": false, "error": "no universe selected" }));
    }

    let mut universe: Vec<Inst> = Vec::new();
    if s.indices {
        universe.extend(index_universe());
    }
    if s.commodities {
        universe.extend(commodity_universe(&s));
    }
    if universe.is_empty() {
        return Json(json!({ "ok": false, "error": "no instruments (scrip master warming?)" }));
    }

    st.log("info", "backtest started (underlying walk-forward)");
    let mut all: Vec<BtTrade> = Vec::new();
    let mut per_inst: Vec<Value> = Vec::new();
    let mut total_bars = 0usize;
    for inst in universe {
        let bars = candles_for(&st.dhan, inst.sid, &inst.exch, &inst.inst_type, &s.timeframe).await;
        total_bars += bars.len();
        let trades = backtest_bars(&bars, &s, &weights);
        let sum = bt_summary(&trades);
        per_inst.push(json!({
            "name": inst.name, "kind": inst.kind, "bars": bars.len(),
            "trades": sum.get("trades").cloned().unwrap_or(json!(0)),
            "winRate": sum.get("winRate").cloned().unwrap_or(json!(0.0)),
            "netPnl": sum.get("netPnl").cloned().unwrap_or(json!(0.0)),
            "costs": sum.get("costs").cloned().unwrap_or(json!(0.0)),
        }));
        all.extend(trades);
    }
    if total_bars == 0 {
        st.log("warn", "backtest: no historical candles (broker feed disconnected)");
        return Json(json!({
            "ok": false,
            "error": "No historical candles returned. Broker feed is disconnected or market is closed - connect Dhan and retry.",
        }));
    }
    let summary = bt_summary(&all);
    let net = summary.get("netPnl").and_then(|x| x.as_f64()).unwrap_or(0.0);
    let n = summary.get("trades").and_then(|x| x.as_i64()).unwrap_or(0);
    st.log("info", &format!("backtest done: {n} trades, net {net:.2}"));
    Json(json!({ "ok": true, "summary": summary, "perInstrument": per_inst, "settings": s }))
}

pub fn router() -> Router<PaState> {
    Router::new()
        .route("/api/pa/snapshot", get(snapshot))
        .route("/api/pa/toggle", post(toggle))
        .route("/api/pa/settings", post(settings_post))
        .route("/api/pa/scan", post(scan_now))
        .route("/api/pa/exit", post(exit_pos))
        .route("/api/pa/reset", post(reset))
        .route("/api/pa/backtest", post(backtest))
}

// ---------------------------------------------------------------------------
// Engine loop
// ---------------------------------------------------------------------------

pub fn spawn(st: PaState) {
    // Background warmer: keeps every instrument in the scan universe seeded into
    // the live-bar store. Dhan serialises REST data calls to ~1/s, so fetching a
    // whole universe inside the scan made later symbols arrive seconds late.
    // Seeding once + letting websocket ticks advance the series moves that cost
    // off the entry path entirely.
    let warmer = st.clone();
    tokio::spawn(async move { warm_loop(warmer).await; });

    tokio::spawn(async move {
        loop {
            let (on, settings, positions, exit_requests) = {
                let Ok(d) = st.inner.lock() else {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                };
                (
                    d.on,
                    d.settings.clone(),
                    d.positions.clone(),
                    d.exit_requests.clone(),
                )
            };

            // Day rollover (IST): reset the daily counter/realised PnL at a fresh day.
            {
                let today = ist_day();
                if let Ok(mut d) = st.inner.lock() {
                    if d.day != today {
                        d.day = today;
                        d.day_pnl = 0.0;
                        d.trades_day = 0;
                        save_doc(&d);
                    }
                }
            }

            // Manage open positions first, even when the entry switch is off.
            if !positions.is_empty() || !exit_requests.is_empty() {
                manage_positions(&st, &positions, &exit_requests, &settings).await;
            }

            if !on {
                tokio::time::sleep(Duration::from_secs(2)).await;
                continue;
            }
            if !in_session(&settings) {
                // Outside the session there is nothing to scan; still wake often
                // enough for the EOD square-off and the next day's open.
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            }

            // Wake on the next websocket tick so a setup that forms between
            // coarse scans is evaluated almost immediately, but never faster
            // than once a second; fall back to a 1s timeout when the feed is
            // quiet so the idle cadence still applies.
            let notify = st.dhan.market.tick_notify();
            let live = tokio::select! {
                _ = notify.notified() => true,
                _ = tokio::time::sleep(Duration::from_secs(1)) => false,
            };
            run_scan(&st, &settings, live).await;
        }
    });
}

/// Instruments selected by the current settings.
fn build_universe(s: &Settings) -> Vec<Inst> {
    let mut universe: Vec<Inst> = Vec::new();
    if s.indices {
        universe.extend(index_universe());
    }
    if s.commodities {
        universe.extend(commodity_universe(s));
    }
    universe
}

/// Keep the scan universe's candle series warm. Each instrument is retried at
/// most once a minute while its live series is missing or stale, so a cold or
/// disconnected feed cannot spam the REST data slot.
async fn warm_loop(st: PaState) {
    let mut attempts: HashMap<i64, i64> = HashMap::new();
    let mut last_opts = 0i64;
    loop {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let (on, s) = {
            let Ok(d) = st.inner.lock() else { continue };
            (d.on, d.settings.clone())
        };
        if !on || !in_session(&s) {
            continue;
        }
        let now = now_secs();
        for inst in build_universe(&s) {
            let fresh = st
                .dhan
                .market
                .live_bars_for(inst.sid, &inst.exch, &s.timeframe, Duration::from_secs(900))
                .map(|b| b.len() >= 40)
                .unwrap_or(false);
            if fresh {
                continue;
            }
            if let Some(t) = attempts.get(&inst.sid) {
                if now - *t < 60 {
                    continue;
                }
            }
            attempts.insert(inst.sid, now);
            let bars = candles_for(&st.dhan, inst.sid, &inst.exch, &inst.inst_type, &s.timeframe).await;
            if !bars.is_empty() {
                st.log(
                    "info",
                    &format!("warm: {} series ready ({} bars)", inst.name, bars.len()),
                );
            }
        }
        // Pre-subscribe the near-ATM option window so the entry path finds a
        // premium in cache instead of paying a subscribe + first-tick wait.
        if now - last_opts >= 60 {
            last_opts = now;
            prewarm_options(&st, &s).await;
        }
    }
}

/// Resolve ATM +/- `n` strikes for both sides of an index so their premiums
/// stream before a signal fires.
fn prewarm_strikes(prefix: &str, spot: f64, n: usize) -> Vec<(i64, String)> {
    let Some(sc) = crate::scrip::get() else {
        return Vec::new();
    };
    let seg = "NSE_FNO";
    let exch = sc.fno_exch(seg, prefix);
    let today = ist_date();
    let Some(expiries) = sc.expiries_for(prefix, exch) else {
        return Vec::new();
    };
    let Some(expiry) = expiries
        .iter()
        .find(|e| e.as_str() >= today.as_str())
        .cloned()
        .or_else(|| expiries.last().cloned())
    else {
        return Vec::new();
    };
    let Some(bucket) = sc.bucket(exch, prefix, &expiry) else {
        return Vec::new();
    };
    let mut strikes: Vec<f64> = bucket.keys().map(|k| *k as f64 / 100.0).collect();
    strikes.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let Some(atm_idx) = strikes
        .iter()
        .enumerate()
        .min_by(|(_, a), (_, b)| {
            (*a - spot)
                .abs()
                .partial_cmp(&(*b - spot).abs())
                .unwrap_or(std::cmp::Ordering::Equal)
        })
        .map(|(i, _)| i)
    else {
        return Vec::new();
    };
    let lo = atm_idx.saturating_sub(n);
    let hi = (atm_idx + n + 1).min(strikes.len());
    let mut out = Vec::new();
    for k in &strikes[lo..hi] {
        for ot in ["CE", "PE"] {
            if let Some(r) = sc.resolve(prefix, &expiry, *k, ot, seg) {
                out.push((r.security_id, seg.to_string()));
            }
        }
    }
    out
}

async fn prewarm_options(st: &PaState, s: &Settings) {
    if !s.indices {
        return;
    }
    let mut subs: Vec<(i64, String)> = Vec::new();
    for inst in index_universe() {
        let spot = feed_ltp(&st.dhan, inst.sid, &inst.exch);
        if spot <= 0.0 {
            continue;
        }
        subs.extend(prewarm_strikes(&inst.prefix, spot, 3));
    }
    if !subs.is_empty() {
        st.dhan.subscribe_options(&subs).await;
    }
}

async fn manage_positions(st: &PaState, positions: &[Pos], exit_requests: &[String], s: &Settings) {
    let trail = s.trail;
    for p in positions {
        let ltp = if p.security_id > 0 {
            ensure_ltp(&st.dhan, p.security_id, &p.exchange).await
        } else {
            0.0
        };
        if ltp <= 0.0 {
            continue;
        }
        let forced = exit_requests.iter().any(|id| id == &p.id);
        let mut sl = p.sl;
        let mut be = p.be_done;
        let mut reason = String::new();

        let profit_dir = p.dir as f64 * (ltp - p.entry);
        // Hard time/clock exits take priority over price levels.
        let hm = {
            let (h, m) = ist_hm();
            h * 60 + m
        };
        let eod_due = s.eod_exit && hm >= hhmm_minutes(&s.session_end);
        let time_due = s.max_hold_min > 0 && now_secs() - p.opened_at >= s.max_hold_min * 60;
        // Trail only after the trade is in profit; never loosen the stop.
        if trail && profit_dir > 0.0 {
            let risk = p.initial_risk.max(ltp * 0.002);
            if !be && profit_dir >= risk {
                sl = p.entry;
                be = true;
            }
            let trail_gap = if p.tradable == "OPTION" {
                p.entry * 0.04
            } else {
                (p.atr * 1.4).max(p.entry * 0.001)
            };
            let cand = ltp - p.dir as f64 * trail_gap;
            if (p.dir > 0 && cand > sl) || (p.dir < 0 && cand < sl) {
                sl = cand;
            }
        }

        if eod_due {
            reason = "EOD".into();
        } else if time_due {
            reason = "TIME".into();
        } else if p.dir > 0 {
            if ltp <= sl {
                reason = if be { "TRAIL".into() } else { "STOP".into() };
            } else if p.tp > 0.0 && ltp >= p.tp {
                reason = "TARGET".into();
            }
        } else if ltp >= sl {
            reason = if be { "TRAIL".into() } else { "STOP".into() };
        } else if p.tp > 0.0 && ltp <= p.tp {
            reason = "TARGET".into();
        }
        if forced && reason.is_empty() {
            reason = "MANUAL".into();
        }

        if !reason.is_empty() {
            close_position(st, p, ltp, &reason, s);
        } else {
            if let Ok(mut d) = st.inner.lock() {
                if let Some(x) = d.positions.iter_mut().find(|x| x.id == p.id) {
                    x.ltp = round2(ltp);
                    x.sl = round2(sl);
                    x.be_done = be;
                    x.pnl = round2(p.dir as f64 * (ltp - p.entry) * p.qty);
                }
                d.exit_requests.retain(|id| id != &p.id);
                save_doc(&d);
            }
        }
    }
}

fn close_position(st: &PaState, p: &Pos, exit: f64, reason: &str, s: &Settings) {
    let slip = slip_price(&p.tradable, s.slippage_ticks);
    let (gross, costs, pnl) = net_pnl(&p.tradable, p.dir, p.entry, exit, p.qty, slip, s.costs_on);
    let _ = gross;
    let c = Closed {
        id: p.id.clone(),
        underlying: p.underlying.clone(),
        kind: p.kind.clone(),
        symbol: p.symbol.clone(),
        side: p.side.clone(),
        dir: p.dir,
        bias: p.bias,
        option_type: p.option_type.clone(),
        qty: p.qty,
        entry: p.entry,
        exit: round2(exit),
        pnl,
        reason: reason.to_string(),
        scenario: p.scenario.clone(),
        confidence: p.confidence,
        factors: p.factors.clone(),
        costs,
        opened_at: p.opened_at,
        closed_at: now_secs(),
    };
    if let Ok(mut d) = st.inner.lock() {
        d.positions.retain(|x| x.id != p.id);
        d.closed.push(c.clone());
        if d.closed.len() > 500 {
            let cut = d.closed.len() - 500;
            d.closed.drain(0..cut);
        }
        d.day_pnl = round2(d.day_pnl + pnl);
        d.exit_requests.retain(|id| id != &p.id);

        // Per-factor telemetry, then nudge the weights of factors with enough
        // samples. Winners get >1.0, losers <1.0, clamped to 0.5..1.5.
        for f in &p.factors {
            let e = d.factors.entry(f.clone()).or_default();
            e.count += 1;
            if pnl > 0.0 {
                e.wins += 1;
            }
            e.pnl = round2(e.pnl + pnl);
        }
        let updates: Vec<(String, f64)> = d
            .factors
            .iter()
            .filter(|(_, v)| v.count >= 8)
            .map(|(k, v)| {
                let wr = v.wins as f64 / v.count as f64;
                let w = (0.75 + (wr - 0.5) * 1.5).clamp(0.5, 1.5);
                (k.clone(), round2(w))
            })
            .collect();
        for (k, w) in updates {
            d.weights.insert(k, w);
        }
        save_doc(&d);
    }
    st.log(
        "info",
        &format!(
            "EXIT {} {} {} @ {:.2} -> {} gross {:.2} costs {:.2} net {:.2}",
            p.underlying, p.side, p.symbol, exit, reason, gross, costs, pnl
        ),
    );
}

async fn run_scan(st: &PaState, s: &Settings, live: bool) {
    // Scan throttle first: a websocket tick allows a fast (>=1s) re-check while
    // the feed is active; a quiet feed still honours the operator's cadence.
    {
        let mut d = match st.inner.lock() {
            Ok(d) => d,
            Err(_) => return,
        };
        let floor = if live { 1 } else { s.scan_secs.max(1) };
        if now_secs() - d.last_scan < floor {
            return;
        }
        d.last_scan = now_secs();
    }

    // Entry gates. These block *execution*, not the readout: the watchlist keeps
    // refreshing so a setup waiting on risk stays visible instead of looking
    // like the engine went silent.
    let (can_enter, block_msg) = {
        let Ok(d) = st.inner.lock() else { return };
        let limit = s.pool * s.daily_loss_pct / 100.0;
        if d.positions.len() as i64 >= s.max_open {
            (
                false,
                Some(format!("max open {} reached - new entries paused", s.max_open)),
            )
        } else if d.trades_day >= s.max_trades_day {
            (
                false,
                Some(format!(
                    "daily trade cap {} reached - new entries paused",
                    s.max_trades_day
                )),
            )
        } else if s.pool > 0.0 && d.day_pnl <= -limit {
            (
                false,
                Some("daily loss cap hit - new entries blocked for today".to_string()),
            )
        } else {
            (true, None)
        }
    };

    let universe = build_universe(s);
    if universe.is_empty() {
        st.log("warn", "no instruments in the selected universe (scrip master warming?)");
        return;
    }

    // Factor weights learned from realised paper trades.
    let weights = {
        let Ok(d) = st.inner.lock() else { return };
        d.weights.clone()
    };

    let mut setups: Vec<(Inst, Setup)> = Vec::new();
    let mut watch: Vec<Value> = Vec::new();

    for inst in universe {
        let bars = candles_for(&st.dhan, inst.sid, &inst.exch, &inst.inst_type, &s.timeframe).await;
        if bars.len() < 46 {
            watch.push(json!({
                "name": inst.name, "kind": inst.kind, "symbol": inst.symbol,
                "dir": 0, "score": 0.0, "scenario": "warming up",
                "entry": 0.0, "stop": 0.0, "target": 0.0, "atr": 0.0,
                "reasons": [], "htf": 0, "bars": bars.len(),
            }));
            continue;
        }
        let (pdh, pdl) = prev_day_levels(&bars);
        let htf_dir = htf_dir_from(&bars, &s.timeframe, &s.htf);
        let vwap = session_vwap(&bars);
        let ctx = AnalyzeCtx {
            rr: s.rr,
            min_conf: s.min_confidence,
            use_forming: s.use_forming,
            htf_dir,
            vwap,
            pdh,
            pdl,
            htf_required: s.htf_required,
            weights: weights.clone(),
        };
        match analyze_ctx(&bars, &ctx) {
            Some(setup) => {
                watch.push(json!({
                    "name": inst.name, "kind": inst.kind, "symbol": inst.symbol,
                    "dir": setup.dir, "score": round2(setup.score),
                    "scenario": setup.scenario,
                    "entry": round2(setup.entry), "stop": round2(setup.stop),
                    "target": round2(setup.target), "atr": round2(setup.atr),
                    "reasons": setup.reasons, "factors": setup.factors,
                    "htf": htf_dir, "vwap": vwap.map(round2).unwrap_or(0.0),
                    "pdh": pdh.map(round2).unwrap_or(0.0), "pdl": pdl.map(round2).unwrap_or(0.0),
                    "bars": bars.len(),
                }));
                setups.push((inst, setup));
            }
            None => {
                let last = bars.last().map(|c| c.close).unwrap_or(0.0);
                watch.push(json!({
                    "name": inst.name, "kind": inst.kind, "symbol": inst.symbol,
                    "dir": 0, "score": 0.0, "scenario": "no setup",
                    "entry": round2(last), "stop": 0.0, "target": 0.0, "atr": 0.0,
                    "reasons": [], "htf": htf_dir,
                    "vwap": vwap.map(round2).unwrap_or(0.0),
                    "bars": bars.len(),
                }));
            }
        }
    }

    // Publish the readout even when nothing can be executed. `signals` is
    // in-memory only (`#[serde(skip)]`), so no disk write is needed here - and
    // skipping it keeps a 1s tick-driven scan cheap.
    if let Ok(mut d) = st.inner.lock() {
        d.signals = watch;
    }

    if !can_enter {
        // Only log on the idle cadence, not on every tick-driven re-check.
        if !live {
            if let Some(m) = &block_msg {
                st.log("warn", m);
            }
        }
        return;
    }

    // Highest-confidence setups first, but never more than the configured
    // positions per underlying, never over the free slot budget, and never over
    // the correlation-group cap (all indices count as one group).
    setups.sort_by(|a, b| b.1.score.partial_cmp(&a.1.score).unwrap_or(std::cmp::Ordering::Equal));
    for (inst, setup) in setups {
        let group = if inst.kind == "INDEX" { "INDEX".to_string() } else { inst.prefix.clone() };
        let (open, max_open, max_group, same_group, same_under, max_under, on) = {
            let Ok(d) = st.inner.lock() else { return };
            let same_group = d
                .positions
                .iter()
                .filter(|p| {
                    let g = if p.kind == "INDEX" { "INDEX".to_string() } else { p.prefix.clone() };
                    g == group
                })
                .count() as i64;
            let same_under = d
                .positions
                .iter()
                .filter(|p| p.underlying == inst.name)
                .count() as i64;
            (
                d.positions.len() as i64,
                d.settings.max_open,
                d.settings.max_open_per_group.max(1),
                same_group,
                same_under,
                d.settings.max_per_underlying.max(1),
                d.on,
            )
        };
        if !on || open >= max_open {
            break;
        }
        if same_under >= max_under {
            continue;
        }
        if same_group >= max_group {
            st.log("info", &format!("{}: correlation group {} at cap {}", inst.name, group, max_group));
            continue;
        }
        if let Err(e) = open_trade(st, &inst, &setup, s).await {
            st.log("warn", &format!("{}: {e}", inst.name));
        }
    }
}

async fn open_trade(st: &PaState, inst: &Inst, setup: &Setup, s: &Settings) -> Result<(), String> {
    if setup.dir == 0 {
        return Err("no direction".into());
    }
    let mut expiry_day = false;
    let mut opt_note = String::new();
    let (security_id, exchange, symbol, side, option_type, lot_size, tradable) =
        if inst.kind == "INDEX" {
            let ot = if setup.dir > 0 { "CE" } else { "PE" };
            let oc = option_context(inst, setup.entry, ot, &st.dhan.market)
                .ok_or_else(|| format!("no ATM {ot} strike resolved (option chain/master warm?)"))?;

            // Expiry-day discipline: no fresh legs after noon and a higher bar.
            if s.expiry_guard && oc.expiry_day {
                let (h, m) = ist_hm();
                if h * 60 + m >= 12 * 60 {
                    return Err("expiry-day: no new option legs after 12:00 IST".into());
                }
                if setup.score < s.min_confidence + 8.0 {
                    return Err(format!(
                        "expiry-day: score {:.1} below raised bar {:.1}",
                        setup.score,
                        s.min_confidence + 8.0
                    ));
                }
            }
            // Implied-vol filter: expensive premium is a poor risk/reward.
            if oc.iv > 0.0 && oc.iv > s.iv_max_pct {
                return Err(format!("IV {:.1}% above cap {:.1}%", oc.iv, s.iv_max_pct));
            }
            opt_note = if oc.oi + oc.vol <= 0.0 {
                format!(" ({} exp {} feed cold: liquidity unverified)", oc.expiry, oc.strike)
            } else {
                format!(
                    " ({} exp {} OI {:.0} vol {:.0} PCR {:.2})",
                    ot, oc.expiry, oc.oi, oc.vol, oc.pcr
                )
            };
            expiry_day = oc.expiry_day;

            let ltp = ensure_ltp(&st.dhan, oc.sid, "NSE_FNO").await;
            if ltp <= 0.0 {
                return Err(format!("no live premium for {} yet", oc.symbol));
            }
            (
                oc.sid,
                "NSE_FNO".to_string(),
                oc.symbol,
                "BUY".to_string(),
                ot.to_string(),
                oc.lot,
                "OPTION".to_string(),
            )
        } else {
            let ltp = ensure_ltp(&st.dhan, inst.sid, &inst.exch).await;
            if ltp <= 0.0 {
                return Err("no live LTP for future".into());
            }
            let side = if setup.dir > 0 { "BUY" } else { "SELL" };
            (
                inst.sid,
                inst.exch.clone(),
                inst.symbol.clone(),
                side.to_string(),
                String::new(),
                inst.lot,
                "FUTURE".to_string(),
            )
        };

    let entry = ensure_ltp(&st.dhan, security_id, &exchange).await;
    if entry <= 0.0 {
        return Err("no fill price available".into());
    }

    // Option legs risk the premium (the underlying stop is not delta-mapped);
    // futures risk the structural invalidation on the underlying chart.
    let (sl, tp, initial_risk) = if tradable == "OPTION" {
        let sl = entry * (1.0 - s.option_sl_pct / 100.0);
        let tp = entry * (1.0 + s.rr * s.option_sl_pct / 100.0);
        (round2(sl.max(0.05)), round2(tp.max(0.1)), round2(entry - sl))
    } else {
        let stop_dist = (setup.entry - setup.stop).abs().max(setup.atr * 0.5);
        let sign = setup.dir as f64;
        let sl = entry - sign * stop_dist;
        let tp = entry + sign * stop_dist * s.rr;
        (round2(sl), round2(tp), round2(stop_dist))
    };

    // Risk-based sizing: keep the rupee risk per trade near the configured % of
    // the pool. Falls back to the operator's fixed lot count when disabled.
    let stop_dist = (entry - sl).abs().max(0.01);
    let risk_budget = if s.pool > 0.0 && s.risk_per_trade_pct > 0.0 {
        s.pool * s.risk_per_trade_pct / 100.0
    } else {
        0.0
    };
    let per_lot_risk = stop_dist * lot_size.max(1.0);
    let mut lots = if risk_budget > 0.0 && per_lot_risk > 0.0 {
        (risk_budget / per_lot_risk).floor().clamp(1.0, 50.0)
    } else {
        s.lots.max(1.0)
    };
    if s.expiry_guard && expiry_day {
        lots = (lots / 2.0).floor().max(1.0);
    }
    let qty = lots * lot_size.max(1.0);

    let pos = Pos {
        id: format!("pa-{}-{}", now_secs(), security_id),
        underlying: inst.name.clone(),
        prefix: inst.prefix.clone(),
        kind: inst.kind.clone(),
        tradable: tradable.clone(),
        security_id,
        exchange,
        symbol,
        side,
        // An option leg is always bought, so its premium exposure is +1 no matter
        // the underlying view; a future carries the signal direction directly.
        dir: if tradable == "OPTION" { 1 } else { setup.dir },
        bias: setup.dir,
        option_type,
        qty: round2(qty),
        lots,
        lot_size,
        entry: round2(entry),
        ltp: round2(entry),
        sl,
        tp,
        initial_risk,
        atr: setup.atr,
        be_done: false,
        opened_at: now_secs(),
        scenario: setup.scenario.clone(),
        confidence: round2(setup.score),
        reasons: setup.reasons.clone(),
        factors: setup.factors.clone(),
        costs: 0.0,
        pnl: 0.0,
    };

    {
        let Ok(mut d) = st.inner.lock() else {
            return Err("state lock".into());
        };
        d.positions.push(pos.clone());
        d.trades_day += 1;
        save_doc(&d);
    }
    st.log(
        "info",
        &format!(
            "ENTRY {} {} {} [{}] conf {:.1} lots {:.2} qty {:.0} @ {:.2} sl {:.2} tp {:.2}{}",
            inst.name, pos.side, pos.symbol, pos.scenario, pos.confidence, lots, qty, entry, sl, tp, opt_note
        ),
    );
    Ok(())
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn bar(t: i64, o: f64, h: f64, l: f64, c: f64, v: f64) -> Candle {
        Candle { time: t, open: o, high: h, low: l, close: c, volume: v }
    }

    fn trend_bars(dir: f64, n: usize) -> Vec<Candle> {
        // A realistic trend: impulse legs with shallower pullbacks. The zigzag
        // leaves confirmed swing highs/lows so HH/HL structure and BOS form,
        // unlike a straight line which has no pivots at all.
        let mut out = Vec::new();
        let mut px = 100.0;
        let leg = 5;
        for i in 0..n {
            let phase = (i / leg) % 2;
            let step = if phase == 0 { dir * 1.4 } else { -dir * 0.55 };
            let o = px;
            let c = px + step;
            let h = o.max(c) + 0.45;
            let l = o.min(c) - 0.45;
            out.push(bar(i as i64 * 300, o, h, l, c, 1000.0 + (i % 5) as f64 * 30.0));
            px = c;
        }
        out
    }

    #[test]
    fn timeframe_and_session_parse() {
        assert_eq!(hhmm_minutes("09:20"), 9 * 60 + 20);
        assert_eq!(hhmm_minutes("15:10"), 15 * 60 + 10);
        assert!(round2(1.234) == 1.23);
        let _ = ist_date();
    }

    #[test]
    fn atr_and_ema_are_positive_on_a_trend() {
        let bars = trend_bars(1.0, 60);
        assert!(atr(&bars, 14) > 0.0);
        let closes: Vec<f64> = bars.iter().map(|c| c.close).collect();
        let e = ema(&closes, 9).unwrap();
        assert!(e > closes[0]);
    }

    #[test]
    fn strong_uptrend_gets_a_long_scenario() {
        let bars = trend_bars(1.0, 91);
        let s = analyze(&bars, 2.0, 40.0).expect("a long setup");
        assert!(s.dir > 0, "dir={}", s.dir);
        assert!(s.stop < s.entry);
        assert!(s.target > s.entry);
        assert!(s.score >= 40.0);
    }

    #[test]
    fn strong_downtrend_gets_a_short_scenario() {
        let bars = trend_bars(-1.0, 91);
        let s = analyze(&bars, 2.0, 40.0).expect("a short setup");
        assert!(s.dir < 0, "dir={}", s.dir);
        assert!(s.stop > s.entry);
        assert!(s.target < s.entry);
    }

    #[test]
    fn flat_chop_has_no_high_confidence_setup() {
        let mut bars = Vec::new();
        let mut px = 100.0;
        for i in 0..90 {
            let c = 100.0 + ((i as f64) * 0.7).sin() * 0.4;
            bars.push(bar(i as i64 * 300, px, px.max(c) + 0.3, px.min(c) - 0.3, c, 900.0));
            px = c;
        }
        assert!(analyze(&bars, 2.0, 85.0).is_none());
    }

    #[test]
    fn cost_model_nets_less_than_gross() {
        let slip = slip_price("OPTION", 1.0);
        let (gross, costs, net) = net_pnl("OPTION", 1, 100.0, 120.0, 75.0, slip, true);
        assert!(gross > 0.0);
        assert!(costs > 0.0);
        assert!(net < gross);
        assert!((gross - costs - net).abs() < 0.02);
    }

    #[test]
    fn prev_day_levels_uses_the_completed_day() {
        let mut bars = Vec::new();
        for i in 0..5 {
            bars.push(bar(86_400 + i * 300, 100.0, 105.0, 95.0, 100.0, 10.0));
        }
        for i in 0..5 {
            bars.push(bar(2 * 86_400 + i * 300, 100.0, 110.0, 90.0, 100.0, 10.0));
        }
        let (pdh, pdl) = prev_day_levels(&bars);
        assert_eq!(pdh, Some(105.0));
        assert_eq!(pdl, Some(95.0));
    }

    #[test]
    fn backtest_produces_finite_trades_on_a_trend() {
        let bars = trend_bars(1.0, 120);
        let s = Settings { min_confidence: 50.0, max_hold_min: 60, eod_exit: false, ..Settings::default() };
        let trades = backtest_bars(&bars, &s, &HashMap::new());
        assert!(!trades.is_empty(), "walk-forward should trade a trend");
        for t in &trades {
            assert!(t.net.is_finite() && t.gross.is_finite() && t.costs >= 0.0);
        }
    }

    #[test]
    fn forming_candle_is_used_when_enabled() {
        let base = trend_bars(1.0, 90);
        let prev = base[base.len() - 1].close;
        let fclose = prev + 0.2;
        let mut bars = base.clone();
        bars.push(bar(999_999, prev, fclose + 0.5, prev - 0.5, fclose, 1500.0));

        let closed = analyze_ctx(&bars, &AnalyzeCtx::simple(2.0, 40.0)).expect("closed setup");
        assert!((closed.entry - prev).abs() < 1e-6, "closed read must ignore the forming bar");

        let mut ctx = AnalyzeCtx::simple(2.0, 40.0);
        ctx.use_forming = true;
        let live = analyze_ctx(&bars, &ctx).expect("forming setup");
        assert!((live.entry - fclose).abs() < 1e-6, "forming read must use the live close");
    }

    #[test]
    fn forming_bar_is_ignored() {
        let mut bars = trend_bars(1.0, 80);
        let before = analyze(&bars, 2.0, 50.0);
        // Append a violent opposite forming bar; the closed-bar read must not
        // flip because the last bar is dropped before analysis.
        bars.push(bar(99_999, 300.0, 500.0, 1.0, 1.0, 9_999_999.0));
        let after = analyze(&bars, 2.0, 50.0);
        assert_eq!(
            before.map(|s| s.dir),
            after.map(|s| s.dir),
            "the forming bar must not repaint the signal"
        );
    }
}
