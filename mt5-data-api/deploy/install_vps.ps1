# Windows VPS Setup Script for MT5 Historical Data API
# Run in an elevated PowerShell prompt (Administrator).

param(
    [string]$InstallDir = "C:\TickVault",
    [string]$PythonExe = "python",
    [string]$ServiceName = "TickVault"
)

$ErrorActionPreference = "Stop"

Write-Host "=== 1. Creating directories ===" -ForegroundColor Cyan
New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null
New-Item -ItemType Directory -Force -Path "$InstallDir\logs" | Out-Null
New-Item -ItemType Directory -Force -Path "$InstallDir\data\parquet" | Out-Null

Set-Location $InstallDir

Write-Host "=== 2. Creating virtual environment & installing dependencies ===" -ForegroundColor Cyan
if (-not (Test-Path "$InstallDir\.venv")) {
    & $PythonExe -m venv "$InstallDir\.venv"
}
& "$InstallDir\.venv\Scripts\python.exe" -m pip install --upgrade pip
& "$InstallDir\.venv\Scripts\pip.exe" install -r "$InstallDir\requirements.txt"

Write-Host "=== 3. Checking .env file ===" -ForegroundColor Cyan
if (-not (Test-Path "$InstallDir\.env")) {
    Copy-Item "$InstallDir\.env.example" "$InstallDir\.env"
    Write-Warning "Created .env from .env.example. Edit $InstallDir\.env with MT5 credentials and API_KEY_PEPPER!"
}

Write-Host "=== 4. Registering Windows Service via NSSM (if installed) ===" -ForegroundColor Cyan
$nssm = Get-Command nssm -ErrorAction SilentlyContinue
if ($null -ne $nssm) {
    $uvicorn = "$InstallDir\.venv\Scripts\uvicorn.exe"
    & nssm install $ServiceName $uvicorn "server.main:app --host 127.0.0.1 --port 8000 --workers 1"
    & nssm set $ServiceName AppDirectory $InstallDir
    & nssm set $ServiceName AppStdout "$InstallDir\logs\service_stdout.log"
    & nssm set $ServiceName AppStderr "$InstallDir\logs\service_stderr.log"
    & nssm set $ServiceName AppRotateFiles 1
    & nssm set $ServiceName AppRotateBytes 10485760
    & nssm set $ServiceName Start SERVICE_AUTO_START
    & nssm set $ServiceName AppRestartDelay 5000
    Write-Host "Service '$ServiceName' installed. Start with: nssm start $ServiceName" -ForegroundColor Green
} else {
    Write-Warning "NSSM not found in PATH. Install NSSM (choco install nssm) or see deploy\nssm_instructions.md."
}

Write-Host "=== 5. Firewall reminder ===" -ForegroundColor Cyan
Write-Host "Ensure port 8000 is NOT exposed publicly; only expose 80/443 for Caddy or use Cloudflare Tunnel."
