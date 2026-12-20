@echo off
REM ---- Desktop app launcher (Windows) ----
REM Double-click to launch the native desktop window (WebView2). The app starts
REM its own embedded backend (algo-server.exe) and opens the UI in a native window.
setlocal
cd /d "%~dp0"
start "" algo-desktop.exe
endlocal
