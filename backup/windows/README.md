# Windows build — complete algo (v0.1.32, source b3472f7)

Pre-built **Windows x86_64** binaries, cross-compiled from Linux
(`x86_64-pc-windows-gnu`, mingw-w64) from the exact same source that is backed up
in this repository (commit `b3472f7`, fixes `8aab2d0`). All build steps finished
with **0 errors**; `cargo test --workspace` passed 612 tests (0 failed).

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
| `algo-server-windows-x86_64-b3472f7.zip` | Server-only bundle (`algo-server.exe` + `static/`) |
| `static/` | The complete frontend (HTML/JS + `.gz`) that `algo-server.exe` serves |
| `start-server.bat` | Double-click: starts the backend + opens the browser at localhost:8080 |
| `start-desktop.bat` | Double-click: starts the native desktop window app |
| `SHA256SUMS` | SHA-256 checksums for every file in this folder |

## What changed in this build (source b3472f7 / fixes 8aab2d0)
- Full Rust workspace release build (`algo-server`, `algo-client`,
  `algo-client-generator`, `algo-desktop`) for Windows x86_64 from the latest
  source; embedded `algo-client.exe` refreshed from the new build.
- Includes all candle-warm / seed-pump fixes: timeframe-aware intraday lookback,
  ordered background seed queue with rate-hold retry, urgent seed priority for
  entry paths/armed/selected/AI-picked underlyings, broadened ATM window
  premium pre-warm, rate-limit accounting on option expiry/chain/daily fetches.
- Complete Rust source archive: `algodhan-rust-source-b3472f7.zip`.
- `cargo test --workspace`: 612 passed, 0 failed (3 ignored); release build OK.

## Carried from previous builds (source a7f6243 / 3067ad9 / 36ec25e)
- Closed Trades + Smart P&L sync, closed-ledger pool, Trade Stats button.
- Entry gates options; strict entry SLA opt-in only.
- Real bid/ask paper fills, hidden entry guards removed, auto square-off safe
  defaults, bounded +green strike walk.
- Dhan tick units, qty-valid two-sided book, SL grid filter, strike SL cooldown.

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
- Built from the same commit as the source backup in this repository (`b3472f7`).
