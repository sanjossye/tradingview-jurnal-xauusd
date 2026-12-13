@echo off
cd /d "%~dp0"
title TradingView Jurnal Server
echo =========================================================
echo   TradingView Jurnal - PostgreSQL 18 - HFM MetaTrader 5
echo =========================================================
echo.

REM --- [1/4] Cek & Pastikan Database Lokal PostgreSQL 18 Aktif (tanpa perlu buka pgAdmin) ---
powershell -NoProfile -Command "try{$c=New-Object System.Net.Sockets.TcpClient('127.0.0.1',5432);$c.Close();exit 0}catch{exit 1}" >nul 2>&1
if "%ERRORLEVEL%"=="0" goto pg_running

echo [1/4] Database PostgreSQL 18 belum aktif, mencoba menyalakan service postgresql-x64-18...
net start postgresql-x64-18 >nul 2>&1
if "%ERRORLEVEL%"=="0" goto pg_wait

powershell -NoProfile -Command "Start-Process -FilePath 'net.exe' -ArgumentList 'start postgresql-x64-18' -Verb RunAs -WindowStyle Hidden -Wait" >nul 2>&1

:pg_wait
powershell -NoProfile -Command "for($i=0;$i -lt 15;$i++){try{$c=New-Object System.Net.Sockets.TcpClient('127.0.0.1',5432);$c.Close();exit 0}catch{Start-Sleep -Milliseconds 500}}; exit 1" >nul 2>&1
if "%ERRORLEVEL%"=="0" (
    echo [1/4] Database PostgreSQL 18 berhasil dinyalakan ^(port 5432^).
    goto check_mt5
)
echo [!] PostgreSQL 18 tidak merespons di port 5432 ^(server akan fallback ke SQLite lokal^).
goto check_mt5

:pg_running
echo [1/4] Database PostgreSQL 18 sudah aktif (port 5432 - tidak perlu buka pgAdmin).

:check_mt5
echo.
tasklist /FI "IMAGENAME eq terminal64.exe" 2>nul | find /I "terminal64.exe" >nul
if "%ERRORLEVEL%"=="0" goto mt5_running

echo [2/4] Membuka HFM MetaTrader 5...
if exist "C:\ProgramData\Microsoft\Windows\Start Menu\Programs\HFM Metatrader 5\HFM MT5.lnk" (
    start "" "C:\ProgramData\Microsoft\Windows\Start Menu\Programs\HFM Metatrader 5\HFM MT5.lnk"
    goto mt5_wait
)
if exist "C:\Program Files\HFM MetaTrader 5\terminal64.exe" (
    start "" "C:\Program Files\HFM MetaTrader 5\terminal64.exe"
    goto mt5_wait
)
echo [!] Shortcut HFM MT5 tidak ditemukan, pastikan path benar.
goto start_server

:mt5_wait
echo Menunggu HFM MT5 siap dan auto-login (10 detik)...
timeout /t 10 /nobreak > nul
goto start_server

:mt5_running
echo [2/4] HFM MetaTrader 5 sudah aktif.

:start_server
echo.
echo [3/4] Membersihkan sesi server lama di port 8000 (jika ada) ^& menyiapkan browser...
powershell -NoProfile -Command "Get-CimInstance Win32_Process -Filter \"Name='python.exe' AND CommandLine LIKE '%server.py%'\" -ErrorAction SilentlyContinue | ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }; Get-NetTCPConnection -LocalPort 8000 -ErrorAction SilentlyContinue | Select-Object -ExpandProperty OwningProcess -Unique | ForEach-Object { Stop-Process -Id $_ -Force -ErrorAction SilentlyContinue }" >nul 2>&1
timeout /t 1 /nobreak > nul
start "" /b powershell -NoProfile -WindowStyle Hidden -Command "for($i=0;$i -lt 30;$i++){try{$c=New-Object System.Net.Sockets.TcpClient('127.0.0.1',8000);$c.Close();Start-Process 'http://127.0.0.1:8000';break}catch{Start-Sleep -Milliseconds 500}}"

echo [4/4] Menjalankan TradingView Jurnal Server (http://127.0.0.1:8000)...
python server.py
pause
