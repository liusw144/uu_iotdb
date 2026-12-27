@echo off
REM One-click 6-process 3C3D UU-IoTDB cluster launcher for Windows (no Docker required).
REM Place in the release root (where sbin\iotdb-datanode.exe & sbin\iotdb-confignode.exe live) or run from deploy\.
setlocal
set ROOT=%~dp0..
if exist "%~dp0sbin\iotdb-datanode.exe" set ROOT=%~dp0
set BIN=%ROOT%\sbin
set CLUSTER_DATA=%ROOT%\cluster_3c3d_data
if not exist "%CLUSTER_DATA%" mkdir "%CLUSTER_DATA%"
set PEERS=1=127.0.0.1:10721,2=127.0.0.1:10722,3=127.0.0.1:10723

echo Starting 3 ConfigNodes (Control 10711-10713, Raft 10721-10723)...
start "UU-IoTDB-CN1" /B "%BIN%\iotdb-confignode.exe" --node-id 1 --host 127.0.0.1 --control-port 10711 --consensus-port 10721 --data-dir "%CLUSTER_DATA%\cn1" --peers "%PEERS%" > "%CLUSTER_DATA%\cn1.log" 2>&1
start "UU-IoTDB-CN2" /B "%BIN%\iotdb-confignode.exe" --node-id 2 --host 127.0.0.1 --control-port 10712 --consensus-port 10722 --data-dir "%CLUSTER_DATA%\cn2" --peers "%PEERS%" > "%CLUSTER_DATA%\cn2.log" 2>&1
start "UU-IoTDB-CN3" /B "%BIN%\iotdb-confignode.exe" --node-id 3 --host 127.0.0.1 --control-port 10713 --consensus-port 10723 --data-dir "%CLUSTER_DATA%\cn3" --peers "%PEERS%" > "%CLUSTER_DATA%\cn3.log" 2>&1

timeout /t 2 /nobreak >nul

echo Starting 3 DataNodes (RPC 6667-6669, REST 18080-18082, Internal 10731-10733, IoTConsensus 10761-10763, Metrics 9091-9093)...
start "UU-IoTDB-DN1" /B "%BIN%\iotdb-datanode.exe" --host 127.0.0.1 --port 6667 --rest-port 18080 --internal-port 10731 --data-consensus-port 10761 --metrics-port 9091 --seed-config-node 127.0.0.1:10711 --data-dir "%CLUSTER_DATA%\dn1" > "%CLUSTER_DATA%\dn1.log" 2>&1
start "UU-IoTDB-DN2" /B "%BIN%\iotdb-datanode.exe" --host 127.0.0.1 --port 6668 --rest-port 18081 --internal-port 10732 --data-consensus-port 10762 --metrics-port 9092 --seed-config-node 127.0.0.1:10711 --data-dir "%CLUSTER_DATA%\dn2" > "%CLUSTER_DATA%\dn2.log" 2>&1
start "UU-IoTDB-DN3" /B "%BIN%\iotdb-datanode.exe" --host 127.0.0.1 --port 6669 --rest-port 18082 --internal-port 10733 --data-consensus-port 10763 --metrics-port 9093 --seed-config-node 127.0.0.1:10711 --data-dir "%CLUSTER_DATA%\dn3" > "%CLUSTER_DATA%\dn3.log" 2>&1

timeout /t 2 /nobreak >nul
echo Checking /readyz on all 3 DataNodes:
curl -s http://127.0.0.1:9091/readyz & echo.
curl -s http://127.0.0.1:9092/readyz & echo.
curl -s http://127.0.0.1:9093/readyz & echo.
echo 3C3D cluster started! Run stop_3c3d.bat to stop all 6 processes.
endlocal
