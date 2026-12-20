# Windows build (v0.1.32)

Refresh (2026-12-20, v0.1.32, source 3067ad9) — cross-compiled from Linux:
- Closed Trades table and Smart P&L now share the last-trading-day scope;
  per-day closed aggregates update in O(1) and feed the snapshot Smart P&L.
- Fresh Windows binaries, installer, portable launcher and zips from 3067ad9.


Refresh (2026-12-20, v0.1.32, source 36ec25e) — cross-compiled from Linux
(`x86_64-pc-windows-gnu`, mingw-w64) + NSIS, 0 errors:

- **Closed ledger pool**: `ClosedAgg::unrecord` for O(1) row replace + snapshot
  cache invalidation on close; Trade Stats reads closed trades only.
- **Trade Stats tab**: "Get Trade Stats Data" button — `/api/rt/stats` fetched
  only on button/filter change, never on the poll loop.
- **Entry gates**: `strict_entry_sla_on` default OFF (checkbox opt-in); removed
  `trend_min_gap_pct`/`trend_knife_edge`, `same_underlying_positions`,
  `live_reversal_block`; margin gate uses `skip_on_margin_block` only.
- Fresh binaries from 36ec25e: `algo-server.exe`, `algo-desktop.exe`,
  `WebView2Loader.dll`, `AlgoTradingSetup.exe`, `algo-desktop-windows-x86_64.zip`,
  `algo-desktop-windows-x86_64-portable.exe`,
  `algo-server-windows-x86_64-36ec25e.zip`, `algo-client.exe`,
  `algo-client-generator.exe`, and `static/` (all `.gz` refreshed).
- `cargo test --workspace`: all pass (0 failed).

Pre-built Windows x86_64 binaries for this repo, built from the exact source in
this commit. Everything needed to install and run on Windows is here.

Refresh (2026-12-08, v0.1.32, source 039dbef) — cross-compiled from Linux
(`x86_64-pc-windows-gnu`, mingw-w64) + NSIS:

- **Auto square-off safe default (fix)**: `auto_square_off_time`,
  `next_day_square_off_time` and `fno_expiry_square_off_time` now default to
  empty (`""`) = never auto-flatten until the operator explicitly sets a HH:MM
  time AND enables the checkbox. A leftover default (15:20) could previously
  flatten a running paper engine even though it was never configured; that is
  fixed.
- **Paper UI gating**: Bid/Ask (real cross-spread) and Slippage controls are
  gated behind `paper_bid_ask_on`; SL/Target stays live-gated; a disabled
  trend-following feature leaves no hidden trend blocks.
- Freshly built from 039dbef: `algo-server.exe`, `algo-desktop.exe`,
  `WebView2Loader.dll`, `AlgoTradingSetup.exe` and the bundle zips
  (`algo-server-windows-x86_64-039dbef.zip`, `algo-desktop-windows-x86_64.zip`).
  Static UI `.gz` assets rebuilt after the HTML updates.
- Note: the unsigned single-file `algo-desktop-windows-x86_64-portable.exe` is
  still the earlier 74fcbc4 build.

Refresh (2026-12-08, v0.1.32, source e4cf0cd) — cross-compiled from Linux
(`x86_64-pc-windows-gnu`, mingw-w64) + NSIS:

- **Real bid/ask paper fills (new)**: `PaperSpread::with_real` applies the live
  ask-bid width read from the quote cache (synthetic 0.1% fallback when a quote
  is missing) to both the per-position mark and the entry fill. NET TP,
  trailing SL and fixed SL logic are unchanged; only the fill/mark spread
  becomes realistic, so a stock-option round trip books the real cross-spread.
  Expect a slightly higher cost per round trip vs the old flat synthetic spread.
- **Stock-leg trend-following unlock (fix)**: with `strict_trend_lock` on and the
  NIFTY trend feature off, the fill-time trend confirmation no longer force-
  activates NIFTY. Previously a stock leg armed by the stock's own trend was
  rejected at fill with "trend confirmation failed". The gate now mirrors the
  `stock_leg_trend_ok` arming condition.
- Static UI `.gz` assets rebuilt after the HTML updates.

Note: the unsigned single-file `algo-desktop-windows-x86_64-portable.exe` in this
folder is from the earlier 74fcbc4 build; the installer (`AlgoTradingSetup.exe`),
`algo-server.exe`, `algo-desktop.exe` and the bundle zips were built from e4cf0cd
(superseded by the 039dbef refresh above).

Refresh (2026-12-06, v0.1.32, source 74fcbc4) — cross-compiled from Linux
(`x86_64-pc-windows-gnu`, mingw-w64) + NSIS:

- **Daily change stays live on a cold / limited feed (74fcbc4)**: the sidebar now
  paints a real LTP even before a previous close is known (a fresh install no
  longer shows only the static symbol names), and the REST quote fallback also
  fires when the app's own `/ws` is open but upstream stock/commodity quotes have
  gone silent - so prices no longer freeze silently while the header says
  "Connected".
- **Control-panel version label fixed**: the installer hard-coded
  `DisplayVersion 0.1.55`; it now reports the real `0.1.32`.
- **Paper fill basis unified (A3/A5)**: every paper row / risk / snapshot is now
  marked and evaluated on the SAME basis - MID for paper, LTP for live - through
  `mark_price`. Entry/exit fill and the margin pre-check use the mid, so the
  display, the trigger level and the booked P&L can no longer disagree.
- **Paper round-trip books exactly one full spread (B8)**: entry books half and
  exit books half, so a paper round trip equals `(exit - entry) * qty` minus
  charges - no double-counted or missing half-spread.
- **Silent exit failures now logged (A1)**: the four `close_position` sites
  (F&O expiry, TREND_EXIT, Super-Order reconcile, square-off-all) log an error
  instead of swallowing it, so a stuck position is debuggable.
- **Poison-safe backup locks (A2)**: `backup.rs` recovers from a poisoned mutex
  (`unwrap_or_else(into_inner)`) instead of panicking.
- **Delayed-exit log clarity (A4/A6)**: the delayed-exit log prints the actually
  booked fill (from the closed row) plus the trigger, and the option doc comment
  matches the behaviour.
- **Tests**: paper mid mark/open-risk and paper round-trip spread booking covered.

From v0.1.55:

- **Strict "+green" premium strike (new)**: "+green only" used to accept a
  strike whose *previous* close was merely positive, so a premium that was
  falling right now still counted as green. A strike is now green only when its
  premium is genuinely rising (positive, above the previous close and the change
  is non-negative). Unknown / flat / falling premium is never green, and the
  cold-feed bypass no longer lets a non-green strike slip in - with no green
  strike the entry is simply held.
- **Premium-chart double confirmation (new)**: a new per-category setting
  (`premiumConfirmOn`, off by default) double-checks a spot-running signal on the
  traded option's OWN premium chart before the fill. With it ON, an entry is only
  allowed when the live forming premium candle is green (and above the previous
  close once a second candle exists), so a spot-only +green price rise that the
  option premium is not confirming is skipped. It reads the concrete contract's
  own candles, engages from the first premium tick, and fails open on a missing /
  cold series so it never blocks trading on absent data.
- **Entry quality fixes carried in** from v0.1.54/v0.1.53 (the signal bar is not
  burned on a failed entry; orders/sec is retried rather than dropped;
  internet-restore auto-reconnect).

From v0.1.53:

- **Internet-restore auto-reconnect (new)**: a device-level internet drop used
  to kill the Dhan socket, and if the outage lasted long enough the feed's
  circuit-breaker parked it for up to 30 minutes - so when the internet came
  back the app still looked "stuck disconnected" until a manual Connect. A
  connectivity watchdog now probes the broker host every few seconds. While the
  socket is streaming it does nothing; the moment a probe succeeds again after
  an offline spell (or the socket stays down while the host is reachable) it
  clears the outage park and restarts the feed automatically. A genuine Dhan
  rate-limit park (internet up, host reachable) is still respected, and it never
  fabricates a login - it only reconnects an already-connected session. The
  status JSON now exposes `internetUp`.
- **Entry quality fixes carried in**: the signal bar is no longer burned on a
  failed entry (retried instead of dropped), and orders/sec is retried rather
  than dropped.

From v0.1.52:

- **A new access token can break out of a rate-limit park (new)**: previously a
  Dhan rate-limit park blocked Connect for the whole countdown even after the
  operator pasted a fresh token, so a new token could never connect until the
  park expired. A submitted token that differs from the parked session now
  clears the park first, so the new credential logs in immediately. A retry with
  the SAME token still honours the park.

From v0.1.51:

- **Pre-market / closed-market Dhan rate-limit fix (new)**: connecting before
  the market opens no longer ends in a long "Feed is cooling down after a Dhan
  rate limit; try Connect again in Ns" countdown. While the exchange is shut a
  silent or absent feed socket is expected, so it is no longer counted toward
  the feed circuit-breaker, and any park left over from the previous session is
  cleared the moment Connect is pressed. This stops the overnight park from
  doubling up to the 30-minute cap and blocking the first pre-market Connect.

From v0.1.50:

- **Paper Trade 2 per-index trend following (new)**: the Paper Trade 2 tab now
  runs the per-index trend follower instead of the NIFTY-wide trend. Every added
  index is read on its OWN chart with the operator's confirmation indicators and
  trades its own side (bullish = CE call leg, bearish = PE put leg, neutral =
  no new leg). NIFTY Trend Following is stripped from this tab and the per-index
  trend engine is pinned ON. Each index can be sideways / trend-reversing on its
  own without touching the others.
- **Auto Trading OFF no longer drops the Paper Trade 2 trend follower**: turning
  Auto Trading OFF cleared the generic entry gates and also silenced the
  engine-pinned per-index trend follower. The engine constraints are now
  re-asserted right after that edge, so the trend-follow button stays ON.
- **One strike per underlying in single-strike mode**: when the selected strike
  count is one, a new strike is blocked on any underlying that already has a
  running position (regardless of side), so a single underlying can never book
  two option contracts at once. Ladder mode is unchanged.
- **Sideways gate restored to the older inline 5-signal read**: "No trade on
  sideways trend" uses the previous HEAD behaviour (fail-open when the series is
  unavailable), evaluated per instrument in the per-index / per-commodity books.

From v0.1.49:

- **Dhan vs Algo P&L Match card (new)**: every live trading tab now compares
  the engine's own P&L with Dhan's broker P&L, security-wise. Algo realised
  (current IST session, net of estimated charges) and open mark-to-market sit
  beside Dhan's realisedProfit / unrealizedProfit for the same contracts, with
  the difference, per-row qty/P&L mismatches, broker-only "untracked" exposure
  and explicit MATCH / MISMATCH / DHAN OFFLINE / WAITING states. It is strictly
  read-only and Dhan is the source of truth; manual or other-strategy trades
  never make the matched totals look wrong.
- **"Send to Iceberg if limit crosses" (new)**: a per-engine ON/OFF switch plus
  a "Max lots / order" number field in the Risk & Quantity row of each trading
  tab. When ON and an entry's total lots exceed the cap (for example 400 lots
  with a 27-lot cap), the engine splits it into child orders of at most the cap,
  with the last child taking the remainder. This works with Super, Normal,
  Forever and Slice; Super children keep their native target/SL legs. The
  child size is also clamped by the exchange freeze quantity and rounded down
  to a whole lot multiple, so no child can cross the venue cap or use a partial
  lot. While ON this switch overrides the legacy Auto Order Slicing config;
  within the cap a single order is sent, and cap 0 means single order (no
  fallback to the old slicing defaults).

From v0.1.48:

- **Strict "Reversal detector" (OFF by default)**: an independent
  ON/OFF switch beside Instant Trend Following. When ON, every auto
  trend-following book first reads the underlying's own market structure on
  CLOSED bars (ATR swing pivots + CHoCH/BOS + EMA20/EMA50 + RSI + volume + bar
  range). A range/choppy regime blocks every new entry; the first structure
  break blocks the OLD side immediately; the opposite side is allowed only after
  the break holds for two closed bars with confirmation score >= 5; and a
  3-minute flip cooldown stops CE/PE whipsaw churn. The gate is category-aware,
  so enabling the NIFTY trend never blocks stock Top-Movers, the liquid scanner,
  or manual orders. It applies to both the legacy and the strict Instant Trend
  paths. Running positions are NEVER force-closed and no "trend flip" exit
  reason is created - they keep their own SL/target/trail.
- **Fail-closed**: when the detector cannot read enough closed structure, no new
  entry is allowed (the block reason is logged).
- **Fill-edge re-check**: delayed paper entries re-read the detector right
  before sending, so a break that lands during the delay still cancels the
  entry.
- A losing close in strict reversal mode also arms a short 60-second per-
  instrument re-entry cooldown, independent of the operator's loss-cooldown
  switch.

From v0.1.47:

- **The whole selected strike ladder now enters together**: a met condition used
  to book only the strikes whose own premium chart happened to confirm on that
  tick, so the operator often saw a single strike trade even after selecting
  several. The selected ladder is now the fire set: once the signal is
  confirmed, every selected strike of that underlying enters at once (CE above
  and PE below for the two-sided modes; no strategy ever books the opposite
  side's strikes).
- **Number of Strikes is the per-side count**: Above / Below ATM fires N strikes,
  Above and below ATM fires N above + N below, Above/Below including ATM adds the
  ATM leg on top (N + 1), and Above and below including ATM is 2N + 1. +green /
  fastest-rising still decides eligibility inside that exact ladder, so a red
  premium is never sourced outside the operator's selection.

From v0.1.46:

- **Never both CE and PE on one underlying**: the one-side-per-underlying guard
  was skipped whenever strict Instant Trend mode was ON, so a confirmed trend
  flip opened the new side on top of the still-running opposite leg. The guard
  now applies to every automatic entry, including Instant Trend: the old leg
  exits on its own SL/target/trail plan (it is never force-closed), and only
  after it closes may the opposite side open. Combined with the already-shipped
  same-strike guard, a strike with a running position can never be entered twice.
- **Number of Strikes semantics corrected** (superseded by v0.1.47 above): the
  including-ATM selection no longer adds a strike beyond the operator's ladder,
  and the +green walk can never reach past that ladder.
- From v0.1.45: **Rate Limit Log now shows the market-session total and recovery time**:
  Paper Trade 1's panel auto-refreshes from every snapshot, so new 429 events
  appear without pressing Refresh. It shows how many rate-limit hits happened
  since the latest 09:15 IST session start (with the session start time and
  current market-open state) alongside the lifetime total. When the data gate
  recovers, a green "LIVE DATA resumed after N.Ns cooldown" row records the
  real pause duration, so it is clear how long live data took to return.
  Burst tails still count toward the session total but do not create duplicate
  log rows.
- From v0.1.44: **Paper tabs no longer stop trading on a full orders/sec window**: the three
  paper books share one simulated orders/sec budget, so a burst from one tab
  could fill the window and then latch the still-true signals in the other tabs
  as "dropped, not retried until the signal resets". On a sustained trend that
  latch never reset, so Paper Trade 2 kept logging "orders/sec window full" and
  never executed an entry. Paper fills now wait for a slot at their own fill
  boundary (they never reach Dhan), while real orders keep the drop-not-hold
  behaviour that protects the broker from chased fills.
- From v0.1.43: **Sidebar day-change fixed (wrong +320 vs real +40)**: the daily-candle
  backfill used the second-newest close as "previous close" even when Dhan had
  not yet published today's forming bar. That made the sidebar show a TWO-day
  move (and the wrong value was shared by every algo tab) until a later REST
  quote silently corrected it. It now uses the newest completed session's close
  as the previous close whenever today's bar is absent, and only falls back to
  the second-newest close once today's bar exists. Weekend display is unchanged.
- **Same-strike duplicate entries blocked in every tab**: a strike/contract that
  already has a running position is never entered a second time. This guard now
  applies to every automatic entry, including "Fresh signal par position" and
  "Condition true rahne tak baar-baar position"; those modes can still open on
  the ladder's OTHER strikes. Previously they were exempt, which let an algo open
  unlimited positions on one strike.
- **Execute Trade In ladder fixed**: the strike mode and Number of Strikes now
  describe exactly the contracts that fire - the ATM leg is never added on top of
  the selected count.
- Bundle now includes the complete updated static UI, installer, updater zip and
  single-file portable launcher built from this source tree.

From v0.1.42: the LIVE-only **Square off all stocks** button in the Realtime
Equity Engine and the strict **Instant strikes + trade on trend change** mode
(only the instant path runs when it is ON; manual / saved strategies keep their
own rules).

From v0.1.40: two new independent **ETF books** plus the trading and UI fixes
since the bundle before it.

- **Bid/Ask charged once at exit**: a paper entry now fills at the mark with
  slippage only (no half spread), and the FULL bid/ask spread is deducted once at
  close together with slippage, exactly where broker charges land. Fresh running
  trades no longer start red by half a spread. Existing open trades booked under
  the old model keep their entry and pay the full spread at exit once.

- **Daily closed-list reset**: every trading tab (Realtime 1/2/3, Paper 1/2/3/4,
  ETF, ETF Paper, Pair Arbitrage, Equity live/paper) now shows only the current
  IST session's closed trades; at the next IST day the list starts empty. The
  stored ledger is untouched - every Trade Stats tab still has the full history
  and the paper wallet keeps its cumulative realised P&L.

- **Paper bid/ask fix**: the paper fill crosses half the spread on entry and the
  other half on exit, but the SL/TP levels were still measured from the mid LTP,
  so the entry-side cost was charged twice and a target hit booked a loss - every
  trade red with bid/ask ON (all paper books). Levels now anchor to the actual
  slipped fill; a target hit pays only the exit-side half-spread + slippage.

- **Realtime ETF Trading** (live Dhan cash-ETF orders) and **ETF Paper Trading**
  (simulated): own settings, strategies, positions, P&L and state files, sharing
  nothing with any other tab. NSE cash ETFs only, quantity units - no strikes,
  CE/PE, premium, lots, indices or commodities. Each has its own **trade-stats
  tab** (own report + CSV), and the four ETF tabs sit together in the nav.
- ETF scanner: liquid-ETF turnover ranking plus a **positive-change "risers"
  top-N** list (`Trade + show top N`, default 5); flat/down ETFs are never armed.
  The riser list is re-derived on read, and the equity change % now uses
  `last - net_change` (previous close), which was the reason every change showed
  0% and the riser list stayed empty.
- New **strict next-day square-off** per ETF book: an ON/OFF checkbox plus an
  IST time (default 09:16). At/after that time only positions carried from a
  previous day are squared off (reason `next_day_square_off`); same-day buys are
  untouched and the engine is not disarmed, so fresh ETF entries continue.
- **Margin allotment fix**: the ETF tabs were editing another book's allotment
  (ETF Paper -> "paper", Realtime ETF -> "realtime"), so their cap stayed Rs 0
  and entries stayed blocked however the panel was set. Every tab now maps to its
  own engine id, and the shared-margin script is pinned to one cached version.
- **Settings save fix**: hidden numeric inputs were posted as strings, which made
  serde reject the whole settings body and silently drop EVERY save in every tab.
- **Instant Trend Following** (opt-in, default OFF) strict mode: bypasses the
  scan/idle cycle, engine-scan interval / bar-close wait, post-flip cooldown and
  the flip persistence window, and logs the commit-to-execution latency.
- Trend-flip **force-close removed**: an opposite confirmed trend no longer
  closes a running leg at a loss; positions exit only on their own SL / trail /
  target.

Build: cross-compiled from Linux with `x86_64-pc-windows-gnu` (mingw-w64), so
the executables depend only on standard Windows system DLLs plus
`WebView2Loader.dll` (bundled below) - no VC++ runtime or admin needed.

Still included from earlier builds: **the MCX commodities section no longer stuck on `-`.**
The old bundled MCX list used made-up ids (`500001..500015`) that are not Dhan
contracts at all, so their quotes never resolved and the sidebar showed no
daily change. On a fresh install that list was also served during the
scrip-master warm-up window and the UI cached it forever. The static fallback is
gone: while the master downloads the API returns an empty list with
`warming: true`, and the sidebar retries and replaces the rows once real
contract ids arrive (CRUDEOIL/COPPER/... with their current expiry ids). Also in
this build:

- Scrip-master warm-up now retries with backoff instead of giving up forever
  after three failed downloads.
- Saved commodity picks survive a restart that starts before the master is ready,
  then get reconciled (stale/rolled/futures-only ids dropped) once it is.
- Every engine tab's commodity picker repopulates when the real list arrives.

Still included from v0.1.31: run a strategy on all selected strikes via each
strike's own premium chart; option type (CE/PE) restricts the scanner universe
instead of being ignored; the one-side-per-underlying guard now blocks the
opposite-side entry instead of force-closing the running leg; and the option
chain segment / scrip resolution fixes.

Still included from earlier versions: the "Trend check before entry" gate, the
AI Trader (Paper + Live) autonomous brain engines, the Auto Experiment engine,
the Market Analysis refresh fix, the anti-fake entry gate, the liquid F&O
scanner and bid/ask paper fills.

## What is in this folder

| File | Purpose |
|------|---------|
| `AlgoTradingSetup.exe` | **Recommended.** Per-user NSIS installer (no admin/UAC). Installs to `%LOCALAPPDATA%\AlgoTrading`, adds Start Menu + Desktop shortcuts and an uninstall entry. |
| `algo-desktop-windows-x86_64-portable.exe` | Single-file portable launcher. Double-click; it self-extracts once and opens the app. No install, no admin. |
| `algo-desktop-windows-x86_64.zip` | Portable folder build: `algo-desktop.exe` + `algo-server.exe` + `WebView2Loader.dll` + `static/`. Unzip and run `algo-desktop.exe`. |
| `algo-server-windows-x86_64-74fcbc4.zip` | Exact-source binary package for source `74fcbc4` (same contents as the portable folder). |
| `algo-server.exe` | Backend server (serves the UI + all APIs). |
| `algo-desktop.exe` | Native window shell (WebView2). Starts `algo-server.exe` and opens the app. |
| `WebView2Loader.dll` | Required next to the shell; must ship with `algo-desktop.exe`. |
| `static/` | The full UI served by the server. |
| `SHA256SUMS` | SHA-256 of every artifact above. |

## Install on Windows

1. Copy `AlgoTradingSetup.exe` to the Windows machine.
2. Run it. Windows SmartScreen may warn because the binary is unsigned - choose
   *More info → Run anyway*.
3. Finish the wizard and let it launch the app.

No installer / no admin alternative: run
`algo-desktop-windows-x86_64-portable.exe` directly.

## Notes

- WebView2 runtime is required (pre-installed on current Windows 10/11). If it is
  missing, install the Microsoft Edge WebView2 Runtime.
- Runtime data (engine state, settings) is written to a `data/` folder next to
  the app / in the user data dir; keep it for persistence, delete it for a clean
  slate.
- `WebView2Loader.dll` must stay in the same folder as `algo-desktop.exe`.

## Verifying a download

```powershell
Get-FileHash .\AlgoTradingSetup.exe -Algorithm SHA256
```

Compare the output with the matching line in `SHA256SUMS`.

## Rebuilding from source

Cross-compile from Linux:

```bash
cargo build --release --target x86_64-pc-windows-gnu -p algo-server
cargo build --release --target x86_64-pc-windows-gnu --manifest-path desktop/Cargo.toml

makensis -DSTAGE="$PWD/dist-windows" -DOUTDIR="$PWD/dist-windows" \
  desktop/scripts/installer-windows.nsi
```

Or on Windows, use `desktop/scripts/build-desktop.ps1`.
