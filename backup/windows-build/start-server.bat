@echo off
REM ---- Algo server launcher (Windows) ----
REM Double-click to start the backend, then open http://localhost:8080 in a browser.
REM The server keeps its runtime state under .\data (created automatically).
setlocal
cd /d "%~dp0"
echo Starting algo-server on http://localhost:8080 ...
start "" http://localhost:8080
algo-server.exe
endlocal
