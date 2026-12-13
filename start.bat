@echo off
cd /d "%~dp0"
title TradingView Jurnal Server
echo ===================================================
echo   Menjalankan HFM MetaTrader 5 ^& TradingView Jurnal
echo ===================================================
echo.

tasklist /FI "IMAGENAME eq terminal64.exe" 2>nul | find /I "terminal64.exe" >nul
if "%ERRORLEVEL%"=="0" goto mt5_running

echo [1/3] Membuka HFM MetaTrader 5...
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
echo [1/3] HFM MetaTrader 5 sudah aktif.

:start_server
echo.
echo [2/3] Menyiapkan pembukaan browser otomatis ke http://127.0.0.1:8000 ...
start "" /b powershell -NoProfile -WindowStyle Hidden -Command "for($i=0;$i -lt 30;$i++){try{$c=New-Object System.Net.Sockets.TcpClient('127.0.0.1',8000);$c.Close();Start-Process 'http://127.0.0.1:8000';break}catch{Start-Sleep -Milliseconds 500}}"

echo [3/3] Menjalankan TradingView Jurnal Server...
python server.py
pause
