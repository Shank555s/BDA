@echo off
setlocal enabledelayedexpansion

title Air Quality — Start Full Pipeline
color 0A

REM ============================================================
REM  KAFKA PATH — must match start_kafka.bat
REM ============================================================
set KAFKA_HOME=C:\kafka

echo ============================================================
echo   REAL-TIME AIR QUALITY MONITORING SYSTEM
echo   Starting Full Pipeline
echo   Producer -^> Spark Streaming -^> Streamlit Dashboard
echo ============================================================
echo.

REM ────────────────────────────────────────────────────────────
REM Pre-flight: confirm Kafka broker is reachable
REM ────────────────────────────────────────────────────────────
echo  [CHECK] Verifying Kafka is listening on port 9092...
netstat -an 2>nul | findstr ":9092" | findstr "LISTENING" >nul
if %ERRORLEVEL% NEQ 0 (
    echo.
    echo  ERROR: Kafka is not listening on port 9092.
    echo  Please run start_kafka.bat first and wait for it to complete.
    echo.
    pause
    exit /b 1
)
echo         Kafka is reachable.
echo.

REM ────────────────────────────────────────────────────────────
REM Clear old output so dashboard starts fresh
REM ────────────────────────────────────────────────────────────
if exist "output\processed_data.csv" (
    del /f /q "output\processed_data.csv"
    echo  [CLEAN] Removed old output\processed_data.csv
)
if exist "output\checkpoint" (
    rmdir /s /q "output\checkpoint"
    echo  [CLEAN] Removed old Spark checkpoint directory
)
echo.

REM ────────────────────────────────────────────────────────────
REM Step 1 — Kafka Producer
REM ────────────────────────────────────────────────────────────
echo  [1/3] Starting Kafka Producer...
start "Air Quality Producer" cmd /k ^
    "title Air Quality Producer && color 05 && python scripts/producer.py"
timeout /t 3 /nobreak >nul
echo         Producer window opened.
echo.

REM ────────────────────────────────────────────────────────────
REM Step 2 — Spark Streaming
REM ────────────────────────────────────────────────────────────
echo  [2/3] Starting Spark Streaming job...
start "Spark Streaming" cmd /k ^
    "title Spark Streaming && color 03 && python scripts/spark_streaming.py"
echo         Spark window opened.
echo         (First batch takes ~30-60 seconds while Spark downloads connectors)
echo.

REM ────────────────────────────────────────────────────────────
REM Step 3 — Streamlit Dashboard
REM ────────────────────────────────────────────────────────────
echo  [3/3] Starting Streamlit Dashboard...
timeout /t 5 /nobreak >nul
start "Dashboard" cmd /k ^
    "title Air Quality Dashboard && color 0E && python -m streamlit run scripts/dashboard.py --server.port 8501"
echo         Dashboard window opened.
echo.

REM ────────────────────────────────────────────────────────────
REM Done
REM ────────────────────────────────────────────────────────────
echo ============================================================
echo   All components started!
echo.
echo   Producer   - sends sensor data every 2 seconds
echo   Spark      - processes data in 10-second micro-batches
echo   Dashboard  - http://localhost:8501
echo.
echo   To stop everything: close each terminal window individually.
echo ============================================================
echo.
echo  Opening dashboard in your browser in 10 seconds...
timeout /t 10 /nobreak >nul
start http://localhost:8501

pause
endlocal
