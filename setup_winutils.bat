@echo off
setlocal

title Setup winutils for PySpark on Windows
color 0B

echo ============================================================
echo   PySpark Windows Setup - Download winutils.exe
echo   Target: C:\hadoop\bin\winutils.exe
echo ============================================================
echo.

REM ────────────────────────────────────────────────────────────
REM Create directory structure
REM ────────────────────────────────────────────────────────────
if not exist "C:\hadoop\bin" (
    mkdir "C:\hadoop\bin"
    echo  [OK] Created C:\hadoop\bin\
) else (
    echo  [OK] C:\hadoop\bin\ already exists.
)

REM Check if winutils already present
if exist "C:\hadoop\bin\winutils.exe" (
    echo  [OK] winutils.exe already present. Nothing to do.
    echo.
    goto :done
)

echo  [DOWNLOAD] Downloading winutils.exe for Hadoop 3.3.x ...
echo.

REM Download both winutils.exe AND hadoop.dll (both required by PySpark on Windows)
set BASE_URL=https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.6/bin

echo  Downloading winutils.exe ...
powershell -Command "Invoke-WebRequest -Uri '%BASE_URL%/winutils.exe' -OutFile 'C:\hadoop\bin\winutils.exe' -UseBasicParsing"

echo  Downloading hadoop.dll ...
powershell -Command "Invoke-WebRequest -Uri '%BASE_URL%/hadoop.dll' -OutFile 'C:\hadoop\bin\hadoop.dll' -UseBasicParsing"

REM Verify both files exist
set MISSING=0
if not exist "C:\hadoop\bin\winutils.exe" set MISSING=1
if not exist "C:\hadoop\bin\hadoop.dll"   set MISSING=1

if %MISSING%==0 (
    echo.
    echo  [SUCCESS] Both files downloaded:
    echo    C:\hadoop\bin\winutils.exe
    echo    C:\hadoop\bin\hadoop.dll
) else (
    echo.
    echo  [FAILED] Automatic download failed. Download manually:
    echo.
    echo    1. Go to: https://github.com/cdarlint/winutils
    echo    2. Navigate to: hadoop-3.3.6 / bin /
    echo    3. Download BOTH:  winutils.exe  AND  hadoop.dll
    echo    4. Save both to:   C:\hadoop\bin\
    echo.
)

:done
echo.
echo  HADOOP_HOME is set to C:\hadoop in spark_streaming.py
echo  No additional environment variable setup needed.
echo.
echo  After this completes, run start_project.bat
echo.

pause
endlocal
