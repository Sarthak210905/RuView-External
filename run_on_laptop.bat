@echo off
title RuView Live Presentation Launcher
color 0b
echo ============================================================
echo      RuView Pro - Live Faculty Presentation System
echo ============================================================
echo.

:: Check Python
python --version >nul 2>&1
if %errorlevel% neq 0 (
    color 0c
    echo [ERROR] Python is not installed or not in PATH on this laptop!
    echo Please install Python 3.10+ from python.org and check "Add to PATH".
    pause
    exit /b 1
)

echo [*] Python detected:
python --version

:: Check websockets library
python -c "import websockets" >nul 2>&1
if %errorlevel% neq 0 (
    echo [*] Installing required 'websockets' library...
    pip install websockets
)

echo.
echo [*] Checking Laptop IP address...
for /f "tokens=2 delims=:" %%a in ('ipconfig ^| findstr /c:"IPv4 Address"') do (
    echo     Found IP:%%a
)

echo.
echo [*] Starting RuView Live Server...
echo [*] Opening Live Radar & 3D Observatory in 3 seconds...
echo.

start "" "http://localhost:3000/ui/observatory.html"
timeout /t 2 >nul
start "" "http://localhost:3000"

python run_live_viewer.py
pause
