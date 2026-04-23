@echo off
setlocal enabledelayedexpansion

title Air Quality Project — Setup Check
color 0A

REM ============================================================
REM  KAFKA PATH — change this if your Kafka is elsewhere
REM ============================================================
set KAFKA_HOME=C:\kafka

echo ============================================================
echo   REAL-TIME AIR QUALITY MONITORING SYSTEM
echo   Setup Environment Check
echo ============================================================
echo.

set PASS=0
set FAIL=0

REM ────────────────────────────────────────────────────────────
REM 1. Check Java
REM ────────────────────────────────────────────────────────────
echo [1/5] Checking Java...
java -version >nul 2>&1
if %ERRORLEVEL%==0 (
    for /f "tokens=3 delims= " %%v in ('java -version 2^>^&1 ^| findstr /i "version"') do (
        echo       OK  Java found: %%v
    )
    set /a PASS+=1
) else (
    echo       FAIL  Java not found.
    echo             Install Java 11+ from: https://adoptium.net/
    echo             Then set JAVA_HOME environment variable.
    set /a FAIL+=1
)
echo.

REM ────────────────────────────────────────────────────────────
REM 2. Check Python
REM ────────────────────────────────────────────────────────────
echo [2/5] Checking Python...
python --version >nul 2>&1
if %ERRORLEVEL%==0 (
    for /f "tokens=*" %%v in ('python --version 2^>^&1') do echo       OK  %%v
    set /a PASS+=1
) else (
    echo       FAIL  Python not found. Install from https://python.org
    set /a FAIL+=1
)
echo.

REM ────────────────────────────────────────────────────────────
REM 3. Check Kafka folder
REM    EDIT THIS PATH if your Kafka is in a different location
REM ────────────────────────────────────────────────────────────
echo [3/5] Checking Kafka at %KAFKA_HOME% ...
if exist "%KAFKA_HOME%\bin\windows\kafka-server-start.bat" (
    echo       OK  Kafka found at %KAFKA_HOME%
    set /a PASS+=1
) else (
    echo       FAIL  Kafka NOT found at %KAFKA_HOME%
    echo.
    echo       HOW TO FIX:
    echo         1. Download Kafka from https://kafka.apache.org/downloads
    echo            - pick the binary: kafka_2.12-3.x.x.tgz
    echo         2. Extract and rename/move so the folder is: C:\kafka
    echo            - C:\kafka\bin\windows\kafka-server-start.bat must exist
    echo         3. OR edit KAFKA_HOME in setup_check.bat and start_kafka.bat
    echo            to match your actual Kafka path.
    set /a FAIL+=1
)
echo.

REM ────────────────────────────────────────────────────────────
REM 4. Check Python packages
REM ────────────────────────────────────────────────────────────
echo [4/5] Checking required Python packages...
set PKG_FAIL=0

for %%p in (kafka pyspark streamlit plotly pandas) do (
    python -c "import %%p" >nul 2>&1
    if !ERRORLEVEL!==0 (
        echo       OK  %%p
    ) else (
        echo       MISSING  %%p
        set PKG_FAIL=1
    )
)

if !PKG_FAIL!==1 (
    echo.
    echo       Some packages are missing. Run:
    echo         pip install -r requirements.txt
    set /a FAIL+=1
) else (
    echo       All packages present.
    set /a PASS+=1
)
echo.

REM ────────────────────────────────────────────────────────────
REM 5. Check output / logs directories
REM ────────────────────────────────────────────────────────────
echo [5/5] Checking project directories...
for %%d in (data logs output scripts) do (
    if not exist "%%d" (
        mkdir "%%d"
        echo       CREATED  %%d\
    ) else (
        echo       OK  %%d\
    )
)
set /a PASS+=1
echo.

REM ────────────────────────────────────────────────────────────
REM Summary
REM ────────────────────────────────────────────────────────────
echo ============================================================
echo   SUMMARY: %PASS% checks passed,  %FAIL% checks failed
echo ============================================================

if %FAIL%==0 (
    echo.
    echo   All checks passed!  You can now run:
    echo     1. start_kafka.bat      - starts Zookeeper + Kafka + creates topic
    echo     2. start_project.bat    - starts Producer + Spark + Dashboard
    echo.
) else (
    echo.
    echo   Please fix the issues above before continuing.
    echo.
)

pause
endlocal
