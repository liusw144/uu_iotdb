@echo off
echo Stopping all UU-IoTDB DataNode and ConfigNode processes...
taskkill /F /IM iotdb-datanode.exe >nul 2>&1
taskkill /F /IM iotdb-confignode.exe >nul 2>&1
echo Done.
