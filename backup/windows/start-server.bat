@echo off
setlocal
cd /d "%~dp0"
echo Starting algo-server on http://localhost:8080 ...
start "" http://localhost:8080
algo-server.exe
endlocal
