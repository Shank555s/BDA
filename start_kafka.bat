@echo off
setlocal enabledelayedexpansion

REM ============================================================
REM  KAFKA PATH — change this if your Kafka is elsewhere
REM ============================================================
set KAFKA_HOME=C:\kafka
set PATH=%KAFKA_HOME%\bin\windows;%PATH%

REM This must match log.dirs in C:\kafka\config\server.properties
set KAFKA_LOGS=C:\Users\Shashank\AppData\Local\Temp\kafka-logs

set KAFKA_CFG=%KAFKA_HOME%\config\server.properties
set TOPIC_NAME=air_quality_data

title Air Quality -- Start Kafka (KRaft mode)
color 0B

echo ============================================================
echo   REAL-TIME AIR QUALITY MONITORING SYSTEM
echo   Starting Kafka (KRaft mode -- no Zookeeper needed)
echo   Kafka path: %KAFKA_HOME%
echo ============================================================
echo.

REM ────────────────────────────────────────────────────────────
REM Verify Kafka exists
REM ────────────────────────────────────────────────────────────
if not exist "%KAFKA_HOME%\bin\windows\kafka-server-start.bat" (
    echo  ERROR: Kafka not found at %KAFKA_HOME%
    echo  Please place Kafka at C:\kafka or edit KAFKA_HOME in this file.
    pause
    exit /b 1
)
echo  Kafka found at %KAFKA_HOME%
echo.

REM ────────────────────────────────────────────────────────────
REM Clean stale log directory (required after any unclean shutdown)
REM ────────────────────────────────────────────────────────────
echo  [CLEAN] Removing stale Kafka log directory...
if exist "%KAFKA_LOGS%" (
    rmdir /s /q "%KAFKA_LOGS%"
    echo          Removed: %KAFKA_LOGS%
) else (
    echo          Already clean.
)
echo.

REM ────────────────────────────────────────────────────────────
REM Step 1 — Format KRaft storage with a fresh cluster UUID
REM (must be done after every clean of the log directory)
REM ────────────────────────────────────────────────────────────
echo  [1/3] Formatting KRaft storage...

REM Generate a random UUID for the cluster
for /f "tokens=*" %%u in ('call "%KAFKA_HOME%\bin\windows\kafka-storage.bat" random-uuid 2^>nul') do set CLUSTER_UUID=%%u

if "!CLUSTER_UUID!"=="" (
    echo       ERROR: Could not generate cluster UUID.
    echo       Make sure Java is installed and JAVA_HOME is set.
    pause
    exit /b 1
)
echo       Cluster UUID: !CLUSTER_UUID!

call "%KAFKA_HOME%\bin\windows\kafka-storage.bat" format -t !CLUSTER_UUID! -c "%KAFKA_CFG%" --standalone

if %ERRORLEVEL%==0 (
    echo       Storage formatted successfully.
) else (
    echo       ERROR: Storage format failed - see output above.
    pause
    exit /b 1
)
echo.

REM ────────────────────────────────────────────────────────────
REM Step 2 — Start Kafka Broker (KRaft: broker + controller combined)
REM ────────────────────────────────────────────────────────────
echo  [2/3] Starting Kafka Broker...
REM Pre-set KAFKA_HEAP_OPTS to bypass the wmic OS-detection in kafka-server-start.bat
REM (wmic was removed in Windows 11 24H2)
start "Kafka Broker" cmd /k "title Kafka Broker && color 02 && set KAFKA_HEAP_OPTS=-Xmx1G -Xms1G && %KAFKA_HOME%\bin\windows\kafka-server-start.bat %KAFKA_CFG%"
echo       Waiting 25 seconds for broker to fully initialise...
timeout /t 25 /nobreak >nul
echo       Kafka Broker ready.
echo.

REM ────────────────────────────────────────────────────────────
REM Step 3 — Verify and create topic
REM ────────────────────────────────────────────────────────────
echo  [3/3] Verifying broker and creating topic...

netstat -an 2>nul | findstr ":9092" | findstr "LISTENING" >nul
if %ERRORLEVEL%==0 (
    echo       Broker confirmed on port 9092.
) else (
    echo       WARNING: Port 9092 not yet visible. Waiting 10 more seconds...
    timeout /t 10 /nobreak >nul
)

call "%KAFKA_HOME%\bin\windows\kafka-topics.bat" ^
    --create ^
    --topic %TOPIC_NAME% ^
    --bootstrap-server localhost:9092 ^
    --partitions 3 ^
    --replication-factor 1 ^
    >nul 2>&1

if %ERRORLEVEL%==0 (
    echo       Topic '%TOPIC_NAME%' created.
) else (
    echo       Topic will be auto-created when the producer starts.
    echo       (This is normal if the topic already exists.)
)
echo.

echo ============================================================
echo   Kafka is running! (KRaft mode -- no Zookeeper^)
echo.
echo   Kafka Broker : port 9092
echo   Topic        : %TOPIC_NAME%
echo.
echo   Next step: run  start_project.bat
echo ============================================================
echo.

pause
endlocal
