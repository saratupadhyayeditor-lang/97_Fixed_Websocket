# Windows build — complete algo (v0.1.32)

Pre-built **Windows x86_64** binaries, cross-compiled from Linux
(`x86_64-pc-windows-gnu`, mingw-w64) from the exact same source that is backed up
in this repository. Both build steps finished with **0 errors**.

## Contents
| File | What it is |
|------|------------|
| `algo-server.exe` | The Rust backend (serves the UI + engine on `http://localhost:8080`) |
| `algo-desktop.exe` | Native desktop window (embedded WebView2) that launches its own backend |
| `WebView2Loader.dll` | Required by `algo-desktop.exe` (x64, matches the build) |
| `static/` | The complete frontend (HTML/JS + `.gz`) that `algo-server.exe` serves |
| `start-server.bat` | Double-click: starts the backend + opens the browser at localhost:8080 |
| `start-desktop.bat` | Double-click: starts the native desktop window app |

## How to run

### Option A — Browser (simplest)
1. Keep `algo-server.exe` + the `static\` folder side by side (as shipped).
2. Double-click `start-server.bat` (or run `algo-server.exe`).
3. Open <http://localhost:8080> in any browser.

### Option B — Native desktop window
1. Keep `algo-desktop.exe`, `algo-server.exe`, `WebView2Loader.dll` + `static\` together.
2. Double-click `start-desktop.bat` (or `algo-desktop.exe`).
3. The app opens in its own native window (uses the built-in Windows WebView2).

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
- Built from the same commit as the source backup in this repository.
