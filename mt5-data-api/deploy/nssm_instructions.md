# Running MT5 Terminal + Data API on Windows VPS

## 1. Auto-start & Auto-login MetaTrader 5 Terminal
MT5 must be running in the user session (or configured with saved login) so the Python `MetaTrader5` package can attach to it:

1. Open MetaTrader 5, log in to your broker account, and check **"Save password"**.
2. Create a Windows **Task Scheduler** task (or place a shortcut in `shell:startup`):
   - **Trigger**: At log on (configure Windows auto-logon for the dedicated VPS user if unattended reboots are needed, or use `terminal64.exe /portable`).
   - **Action**: Start `C:\Program Files\MetaTrader 5\terminal64.exe`
   - **Settings**: "If the task fails, restart every 1 minute".

## 2. Run the FastAPI Server with NSSM
1. Install NSSM: `choco install nssm` (or download from nssm.cc).
2. Run `deploy\install_vps.ps1` as Administrator.
3. Create your first API key:
   ```powershell
   cd C:\mt5-data-api
   .\.venv\Scripts\python.exe -m server.auth create --name macbook --rate-limit 120
   ```
4. Start the service:
   ```powershell
   nssm start MT5DataAPI
   ```
   > **Important**: Because MT5 IPC requires the same Windows user session as `terminal64.exe`, set the NSSM service **"Log on"** account to the same Windows user running MetaTrader 5 (not `LocalSystem`).

## 3. HTTPS Reverse Proxy (Caddy or Cloudflare Tunnel)
### Option A: Caddy (Recommended for direct VPS IP + domain)
1. Point your domain `data.yourdomain.com` A-record to the VPS public IP.
2. Open Windows Firewall ports **80** and **443** (keep **8000** closed!).
3. Run Caddy with `deploy\Caddyfile`:
   ```powershell
   caddy run --config C:\mt5-data-api\deploy\Caddyfile
   ```

### Option B: Cloudflare Tunnel (Zero open inbound ports)
1. Install `cloudflared` on the Windows VPS.
2. Authenticate and route `data.yourdomain.com` to `http://127.0.0.1:8000`.
3. No inbound firewall ports needed on the VPS.
