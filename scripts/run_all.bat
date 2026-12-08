@echo off
REM Starts the broker, 3 index shards, 3 replicas, 4 P2P peers and the gateway (each in its
REM own console window), then runs the client here. Run from the repo root:
REM   scripts\run_all.bat
cd /d "%~dp0.."
if not exist logs mkdir logs

start "broker 9000" python broker\broker.py
timeout /t 1 /nobreak >nul

for %%p in (8001 8002 8003) do start "shard %%p" python index_node\index_node.py %%p
for %%p in (8011 8012 8013) do start "replica %%p" python replica\replica.py %%p
timeout /t 2 /nobreak >nul

start "peer 9101" python p2p\peer.py 9101
timeout /t 1 /nobreak >nul
for %%p in (9102 9103 9104) do (
  start "peer %%p" python p2p\peer.py %%p --join 9101
  timeout /t 1 /nobreak >nul
)
timeout /t 2 /nobreak >nul
python scripts\p2p_cli.py publish 9101 >nul

start "gateway 8000" python gateway\gateway.py
timeout /t 2 /nobreak >nul

start "web UI 8080" python webui\server.py

echo.
echo Open http://127.0.0.1:8080 in a browser for the web UI.
echo All services started. 1 search, 2 add/update, 3 sync status, 4-5 peer-to-peer, 6-8 coordination, 9 quit.
echo.
python client\client.py

echo.
echo Client exited. Close the other console windows to stop the services.