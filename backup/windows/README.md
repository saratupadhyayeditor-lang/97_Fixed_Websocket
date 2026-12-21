# Windows build — complete algo (v0.1.32, source a7f6243)

Pre-built **Windows x86_64** binaries, cross-compiled from Linux
(`x86_64-pc-windows-gnu`, mingw-w64) from the exact same source that is backed up
in this repository (commit `a7f6243`). All build steps finished with **0 errors**.

## Contents
| File | What it is |
|------|------------|
| `algo-server.exe` | The Rust backend (serves the UI + engine on `http://localhost:8080`) |
| `algo-desktop.exe` | Native desktop window (embedded WebView2) that launches its own backend |
| `WebView2Loader.dll` | Required by `algo-desktop.exe` (x64, matches the build) |
| `algo-client.exe` | Client app for remote/paired connections (bundled by the generator) |
| `algo-client-generator.exe` | Client generator (embeds the fresh `algo-client.exe`) |
| `AlgoTradingSetup.exe` | Per-user NSIS installer (no admin/UAC) — installs the desktop app |
| `algo-desktop-windows-x86_64-portable.exe` | Single-file launcher (self-extracts server + UI) |
| `algo-desktop-windows-x86_64.zip` | Portable folder bundle (`algo-desktop.exe` + `algo-server.exe` + DLL + `static/`) |
| `algo-server-windows-x86_64-a7f6243.zip` | Server-only bundle (`algo-server.exe` + `static/`) |
| `static/` | The complete frontend (HTML/JS + `.gz`) that `algo-server.exe` serves |
| `start-server.bat` | Double-click: starts the backend + opens the browser at localhost:8080 |
| `start-desktop.bat` | Double-click: starts the native desktop window app |
| `SHA256SUMS` | SHA-256 checksums for every file in this folder |

## What changed in this build (source a7f6243)
- Complete Rust application source archive (server, client, client-generator,
  desktop, core, web, dhan + static frontend): `algodhan-rust-source-a7f6243.zip`.
- Rebuilt Windows x86_64 release binaries from this exact source:
  `algo-server.exe`, `algo-desktop.exe`, `WebView2Loader.dll`,
  `AlgoTradingSetup.exe`, `algo-desktop-windows-x86_64.zip`,
  `algo-desktop-windows-x86_64-portable.exe`,
  `algo-server-windows-x86_64-a7f6243.zip`, `algo-client.exe`,
  `algo-client-generator.exe` (embedded `algo-client.exe` refreshed).
- `cargo test --workspace`: 520 server tests + core/web/dhan tests pass
  (0 failed; 3 ignored).

## Carried from previous builds (source 3067ad9 / 36ec25e)
- **Closed Trades + Smart P&L sync**: both use the same last-trading-day scope;
  per-day closed aggregates update in O(1) on close or row replace.
- **Closed ledger pool**: `ClosedAgg::unrecord` for O(1) row replace + snapshot
  cache invalidation on close; Trade Stats reads closed trades only.
- **Trade Stats tab**: "Get Trade Stats Data" button — `/api/rt/stats` fetched
  only on button press or filter change, never on the poll loop.
- **Entry gates**: `strict_entry_sla_on` defaults OFF (opt-in via checkbox);
  removed `trend_min_gap_pct`/`trend_knife_edge`, `same_underlying_positions`,
  `live_reversal_block`; margin gate uses `skip_on_margin_block` only.
- Earlier history: NDJSON closed-trades archive, real bid/ask paper fills, hidden
  entry guards removed, auto square-off safe defaults, bounded +green strike walk.

## How to run

### Option A — Installer (recommended)
1. Copy `AlgoTradingSetup.exe` to Windows and run it (per-user install, no admin).
2. Finish the wizard and let it launch the app.

### Option B — Browser (simplest, no install)
1. Keep `algo-server.exe` + the `static\` folder side by side (as shipped).
2. Double-click `start-server.bat` (or run `algo-server.exe`).
3. Open <http://localhost:8080> in any browser.

### Option C — Native desktop window
1. Keep `algo-desktop.exe`, `algo-server.exe`, `WebView2Loader.dll` + `static\` together.
2. Double-click `start-desktop.bat` (or `algo-desktop.exe`).
3. The app opens in its own native window (uses the built-in Windows WebView2).

### Option D — Single-file portable
1. Run `algo-desktop-windows-x86_64-portable.exe` directly (self-extracts to the data folder).

## Requirements
- Windows 10 / 11 (x86_64).
- **WebView2 Runtime** for the desktop app — pre-installed on Windows 11 and most
  Windows 10. If missing, get it from Microsoft ("Evergreen WebView2 Runtime").
  The plain `algo-server.exe` + browser path never needs WebView2.
- Internet for the live Dhan feed / scrip-master.

## Notes
- First run creates a local `data\` folder for runtime state (config, engine state,
  trade history). Log in / set your Dhan credentials in the UI — credentials are
  **not** shipped in this repo or these binaries.
- Windows Firewall will prompt on the first run of `algo-server.exe` to allow the
  local port; allow it. To reach the UI from another device on your LAN, open
  `http://<this-PC-IP>:8080`.
- These binaries are **unsigned**. Windows SmartScreen may warn on first launch;
  choose "More info → Run anyway" (only do this because you trust this source).
- Built from the same commit as the source backup in this repository (`a7f6243`).
