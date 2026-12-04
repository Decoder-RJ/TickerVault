@echo off
setlocal
cd /d "%~dp0"

if not exist ".venv\Scripts\python.exe" (
    echo [1/3] Creating Python virtual environment...
    python -m venv .venv
    echo [2/3] Installing dependencies...
    .venv\Scripts\python.exe -m pip install --upgrade pip
    .venv\Scripts\pip.exe install -r requirements.txt
)

if not exist ".env" (
    if exist ".env.example" (
        copy ".env.example" ".env" >nul
        echo Created .env from .env.example. Please set BOOTSTRAP_API_KEY and API_KEY_PEPPER in .env!
    )
)

echo [3/3] Starting MT5 Historical Data API on 127.0.0.1:8000 (workers=1)...
.venv\Scripts\uvicorn.exe server.main:app --host 127.0.0.1 --port 8000 --workers 1
pause
